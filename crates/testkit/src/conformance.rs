//! Checks a host's sections against the contract the engine relies on.
//!
//! Run [`check_export`] and [`check_erasure`] from the host's own tests, against a database (or
//! remote system) seeded with data for a test subject:
//!
//! - [`check_export`]: `plan` returns the same partitions twice, and every partition extracts.
//! - [`check_erasure`]: `erase` finishes, a replayed `erase` removes nothing and succeeds,
//!   `verify_erased` then answers `true`, and an export planned after the erasure has no rows.
//!
//! Both check every [`SectionError`] they meet for the subject's id and its identifier, since
//! error messages are stored on tasks and jobs where operators read them, and both honour
//! [`Section::timeout`]. The check is a substring match, so give the test subject an id and
//! identifiers that cannot occur by chance, such as UUIDs.
//!
//! A section with a [`Section::namespace`] gets the identifier in that namespace from the
//! `identifiers` passed in, as the worker hands it the job's.
//!
//! The checks call the section the way the worker does, but in one process, one call after
//! another, with a fresh [`JobId`] per check and attempt 1. They prove the contract for the data
//! the host seeded; they do not replace tests of the section's own queries.

use std::fmt;
use std::future::Future;
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    EraseContext, ErasePolicy, ExportPolicy, ExtractContext, JobId, Namespace, Partition,
    PlanContext, RowSink, Section, SectionEraser, SectionError, SectionErrorKind,
    SubjectIdentifiers, SubjectRef,
};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

/// How many `erase` calls [`check_erasure`] makes before it reports that erasure never
/// finishes. The worker has no such limit, so this only bounds a test.
pub const MAX_ERASE_BATCHES: u64 = 10_000;

/// The section call a violation was found in.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Call {
    /// [`Section::plan`].
    Plan,
    /// [`Section::extract`].
    Extract,
    /// [`SectionEraser::erase`].
    Erase,
    /// [`SectionEraser::verify_erased`].
    Verify,
}

impl fmt::Display for Call {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Plan => "plan",
            Self::Extract => "extract",
            Self::Erase => "erase",
            Self::Verify => "verify_erased",
        })
    }
}

/// A broken contract. Its message never contains subject data, so a test may print it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Violation {
    /// The eraser's name is not the section's.
    #[error("eraser {eraser:?} does not belong to section {section:?}")]
    NameMismatch {
        /// [`Section::name`].
        section: String,
        /// [`SectionEraser::name`].
        eraser: String,
    },
    /// A second `plan` for the same subject and `as_of` returned other partitions. Part numbers
    /// and blob keys come from the plan, so a retried plan would duplicate or lose parts.
    #[error("plan is not deterministic: a second call returned other partitions")]
    PlanNotDeterministic,
    /// A call failed. The message is the section's own, already checked for the subject's id.
    #[error("{call} failed ({kind:?}): {message}")]
    Failed {
        /// The call that failed.
        call: Call,
        /// The error's kind.
        kind: SectionErrorKind,
        /// The error's message.
        message: String,
    },
    /// The section names a namespace the identifiers passed in have no identifier for. A job
    /// like that fails at planning.
    #[error("the section keys its data by namespace {namespace:?}, and no identifier was given")]
    MissingIdentifier {
        /// [`Section::namespace`].
        namespace: Namespace,
    },
    /// A call failed with the subject's id or identifier in its message. The message is
    /// withheld.
    #[error("{call} failed with the subject's id or identifier in its error message")]
    SubjectInError {
        /// The call that failed.
        call: Call,
    },
    /// A call ran past [`Section::timeout`].
    #[error("{call} ran past the section's timeout of {timeout:?}")]
    TimedOut {
        /// The call that ran too long.
        call: Call,
        /// The section's timeout.
        timeout: Duration,
    },
    /// `erase` still removed rows after [`MAX_ERASE_BATCHES`] calls.
    #[error("erase still removed rows after {0} calls")]
    EraseNeverFinished(u64),
    /// `erase`, called again after it had returned 0, removed rows. A replay after a lost lease
    /// must find nothing left.
    #[error("a replayed erase removed {0} rows")]
    ReplayedEraseRemoved(u64),
    /// `verify_erased` answered `false` after `erase` had returned 0.
    #[error("verify_erased answered false after erase had finished")]
    NotErased,
    /// An export planned after the erasure still found rows.
    #[error("an export after the erasure still found {0} rows")]
    RowsAfterErasure(u64),
}

/// What [`check_export`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ExportReport {
    /// Partitions the plan returned.
    pub partitions: usize,
    /// Rows extracted from all of them.
    pub rows: u64,
}

/// What [`check_erasure`] found.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ErasureReport {
    /// Rows the erasure removed, as `erase` reported them.
    pub erased: u64,
    /// `erase` calls until it returned 0, that one included.
    pub batches: u64,
}

/// Plans the subject's export twice, checks both plans match, and extracts every partition.
///
/// A section that is not exported is still planned and extracted: the engine never calls it,
/// but its implementation should hold up anyway.
///
/// # Errors
/// The first [`Violation`] found.
pub async fn check_export(
    section: &dyn Section,
    subject: &SubjectRef,
    identifiers: &SubjectIdentifiers,
    as_of: OffsetDateTime,
) -> Result<ExportReport, Violation> {
    let who = Who::resolve(section, subject, identifiers)?;
    let partitions = plan(section, &who, as_of).await?;
    if plan(section, &who, as_of).await? != partitions {
        return Err(Violation::PlanNotDeterministic);
    }
    let rows = extract_all(section, &who, as_of, &partitions).await?;
    Ok(ExportReport {
        partitions: partitions.len(),
        rows,
    })
}

/// Erases the subject from the section the way an erase task does, then checks that the
/// erasure is complete and that a replay is harmless.
///
/// For an exported section whose policy deletes rows (`Explicit` or `External`), an export
/// planned afterwards must find no rows. A `Cascade` section loses its rows when another
/// section is erased: erase that one first, or call this with an eraser that stands in for it.
/// A `RetainedPseudonymised` section keeps its rows, so only `verify_erased` is checked.
///
/// # Errors
/// The first [`Violation`] found.
pub async fn check_erasure(
    section: &dyn Section,
    eraser: &dyn SectionEraser,
    subject: &SubjectRef,
    identifiers: &SubjectIdentifiers,
    as_of: OffsetDateTime,
) -> Result<ErasureReport, Violation> {
    if eraser.name() != section.name() {
        return Err(Violation::NameMismatch {
            section: section.name().to_owned(),
            eraser: eraser.name().to_owned(),
        });
    }
    let who = Who::resolve(section, subject, identifiers)?;
    let job = JobId::new();
    // Every call gets the same placeholder, as the worker's erase tasks do.
    let batch = Partition {
        bounds: serde_json::json!({}),
        cost: 1,
    };
    let erase = || {
        let cx = EraseContext::new(subject, as_of, job, 1, CancellationToken::new())
            .with_identifier(who.identifier);
        let batch = &batch;
        async move { eraser.erase(&cx, batch).await }
    };
    let mut report = ErasureReport {
        erased: 0,
        batches: 0,
    };
    loop {
        if report.batches == MAX_ERASE_BATCHES {
            return Err(Violation::EraseNeverFinished(report.batches));
        }
        report.batches += 1;
        let removed = bounded(section, &who, Call::Erase, erase()).await?;
        if removed == 0 {
            break;
        }
        report.erased = report.erased.saturating_add(removed);
    }
    let replayed = bounded(section, &who, Call::Erase, erase()).await?;
    if replayed != 0 {
        return Err(Violation::ReplayedEraseRemoved(replayed));
    }
    let cx = EraseContext::new(subject, as_of, job, 1, CancellationToken::new())
        .with_identifier(who.identifier);
    if !bounded(section, &who, Call::Verify, eraser.verify_erased(&cx)).await? {
        return Err(Violation::NotErased);
    }
    let deletes = matches!(
        section.erase_policy(),
        ErasePolicy::Explicit | ErasePolicy::External { .. } | ErasePolicy::Processor { .. }
    );
    if deletes && section.export_policy() == ExportPolicy::Exported {
        let partitions = plan(section, &who, as_of).await?;
        let rows = extract_all(section, &who, as_of, &partitions).await?;
        if rows != 0 {
            return Err(Violation::RowsAfterErasure(rows));
        }
    }
    Ok(report)
}

/// The subject as one section sees it: its ref and its identifier in the section's namespace.
struct Who<'a> {
    subject: &'a SubjectRef,
    identifier: Option<&'a str>,
}

impl<'a> Who<'a> {
    fn resolve(
        section: &dyn Section,
        subject: &'a SubjectRef,
        identifiers: &'a SubjectIdentifiers,
    ) -> Result<Self, Violation> {
        let identifier = match section.namespace() {
            None => None,
            Some(namespace) => Some(
                identifiers
                    .get(&namespace)
                    .ok_or(Violation::MissingIdentifier { namespace })?,
            ),
        };
        Ok(Self {
            subject,
            identifier,
        })
    }

    /// Whether `message` names the subject.
    fn named_in(&self, message: &str) -> bool {
        message.contains(self.subject.id())
            || self
                .identifier
                .is_some_and(|identifier| message.contains(identifier))
    }
}

async fn plan(
    section: &dyn Section,
    who: &Who<'_>,
    as_of: OffsetDateTime,
) -> Result<Vec<Partition>, Violation> {
    let cx = PlanContext::new(who.subject, as_of, JobId::new(), CancellationToken::new())
        .with_identifier(who.identifier);
    bounded(section, who, Call::Plan, section.plan(&cx)).await
}

async fn extract_all(
    section: &dyn Section,
    who: &Who<'_>,
    as_of: OffsetDateTime,
    partitions: &[Partition],
) -> Result<u64, Violation> {
    let job = JobId::new();
    let mut sink = Counter(0);
    for partition in partitions {
        let cx = ExtractContext::new(
            who.subject,
            partition,
            as_of,
            job,
            1,
            CancellationToken::new(),
        )
        .with_identifier(who.identifier);
        bounded(section, who, Call::Extract, section.extract(&cx, &mut sink)).await?;
    }
    Ok(sink.0)
}

/// Runs one call under the section's timeout and turns its error into a [`Violation`].
async fn bounded<T>(
    section: &dyn Section,
    who: &Who<'_>,
    call: Call,
    future: impl Future<Output = Result<T, SectionError>>,
) -> Result<T, Violation> {
    let outcome = match section.timeout() {
        Some(timeout) => tokio::time::timeout(timeout, future)
            .await
            .map_err(|_| Violation::TimedOut { call, timeout })?,
        None => future.await,
    };
    outcome.map_err(|error| {
        if who.named_in(&error.message) {
            Violation::SubjectInError { call }
        } else {
            Violation::Failed {
                call,
                kind: error.kind,
                message: error.message,
            }
        }
    })
}

/// Counts rows and keeps none: the checks only need how many there were.
struct Counter(u64);

#[async_trait]
impl RowSink for Counter {
    async fn push(&mut self, _row: serde_json::Value) -> Result<(), SectionError> {
        self.0 += 1;
        Ok(())
    }
}
