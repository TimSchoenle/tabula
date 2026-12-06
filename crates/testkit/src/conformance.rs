//! Checks a host's sections against the contract the engine relies on.
//!
//! Run [`check_export`] and [`check_erasure`] from the host's own tests, against a database (or
//! remote system) seeded with data for a test subject:
//!
//! - [`check_export`]: `plan` returns the same partitions twice, and every partition extracts.
//! - [`check_erasure`]: `erase` finishes, a replayed `erase` removes nothing and succeeds,
//!   `verify_erased` then answers `true`, and an export planned after the erasure has no rows.
//!
//! Both check every [`SectionError`] they meet for the subject's id, since error messages are
//! stored on tasks and jobs where operators read them, and both honour [`Section::timeout`]. The
//! id check is a substring match, so give the test subject an id that cannot occur by chance,
//! such as a UUID.
//!
//! The checks call the section the way the worker does, but in one process, one call after
//! another, with a fresh [`JobId`] per check and attempt 1. They prove the contract for the data
//! the host seeded; they do not replace tests of the section's own queries.

use std::fmt;
use std::future::Future;
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    EraseContext, ErasePolicy, ExportPolicy, ExtractContext, JobId, Partition, RowSink, Section,
    SectionEraser, SectionError, SectionErrorKind, SubjectRef,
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
    /// A call failed with the subject's id in its message. The message is withheld.
    #[error("{call} failed with the subject's id in its error message")]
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
    as_of: OffsetDateTime,
) -> Result<ExportReport, Violation> {
    let partitions = plan(section, subject, as_of).await?;
    if plan(section, subject, as_of).await? != partitions {
        return Err(Violation::PlanNotDeterministic);
    }
    let rows = extract_all(section, subject, as_of, &partitions).await?;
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
    as_of: OffsetDateTime,
) -> Result<ErasureReport, Violation> {
    if eraser.name() != section.name() {
        return Err(Violation::NameMismatch {
            section: section.name().to_owned(),
            eraser: eraser.name().to_owned(),
        });
    }
    let job = JobId::new();
    // Every call gets the same placeholder, as the worker's erase tasks do.
    let batch = Partition {
        bounds: serde_json::json!({}),
        cost: 1,
    };
    let erase = || {
        let cx = EraseContext::new(subject, as_of, job, 1, CancellationToken::new());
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
        let removed = bounded(section, subject, Call::Erase, erase()).await?;
        if removed == 0 {
            break;
        }
        report.erased = report.erased.saturating_add(removed);
    }
    let replayed = bounded(section, subject, Call::Erase, erase()).await?;
    if replayed != 0 {
        return Err(Violation::ReplayedEraseRemoved(replayed));
    }
    let cx = EraseContext::new(subject, as_of, job, 1, CancellationToken::new());
    if !bounded(section, subject, Call::Verify, eraser.verify_erased(&cx)).await? {
        return Err(Violation::NotErased);
    }
    let deletes = matches!(
        section.erase_policy(),
        ErasePolicy::Explicit | ErasePolicy::External { .. }
    );
    if deletes && section.export_policy() == ExportPolicy::Exported {
        let partitions = plan(section, subject, as_of).await?;
        let rows = extract_all(section, subject, as_of, &partitions).await?;
        if rows != 0 {
            return Err(Violation::RowsAfterErasure(rows));
        }
    }
    Ok(report)
}

async fn plan(
    section: &dyn Section,
    subject: &SubjectRef,
    as_of: OffsetDateTime,
) -> Result<Vec<Partition>, Violation> {
    bounded(section, subject, Call::Plan, section.plan(subject, as_of)).await
}

async fn extract_all(
    section: &dyn Section,
    subject: &SubjectRef,
    as_of: OffsetDateTime,
    partitions: &[Partition],
) -> Result<u64, Violation> {
    let job = JobId::new();
    let mut sink = Counter(0);
    for partition in partitions {
        let cx = ExtractContext::new(subject, partition, as_of, job, 1, CancellationToken::new());
        bounded(
            section,
            subject,
            Call::Extract,
            section.extract(&cx, &mut sink),
        )
        .await?;
    }
    Ok(sink.0)
}

/// Runs one call under the section's timeout and turns its error into a [`Violation`].
async fn bounded<T>(
    section: &dyn Section,
    subject: &SubjectRef,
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
        if error.message.contains(subject.id()) {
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
