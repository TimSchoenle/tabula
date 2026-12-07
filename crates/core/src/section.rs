//! The contract a host implements for each data area it can export or erase.

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use crate::id::{JobId, SubjectRef};
use crate::model::{Partition, TaskClass};
use crate::namespace::Namespace;

/// What [`Section::plan`] works on.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct PlanContext<'a> {
    /// The data subject.
    pub subject: &'a SubjectRef,
    /// The subject's identifier in the section's [`Section::namespace`]; `None` for a section
    /// without one.
    pub identifier: Option<&'a str>,
    /// When the job was requested. A retried plan sees the same value.
    pub as_of: OffsetDateTime,
    /// The job the task belongs to, for idempotency keys and logs.
    pub job: JobId,
    /// As [`ExtractContext::cancel`].
    pub cancel: CancellationToken,
}

impl<'a> PlanContext<'a> {
    /// A context for one plan attempt, with no identifier.
    #[must_use]
    pub const fn new(
        subject: &'a SubjectRef,
        as_of: OffsetDateTime,
        job: JobId,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            subject,
            identifier: None,
            as_of,
            job,
            cancel,
        }
    }

    /// Sets the subject's identifier in the section's namespace.
    #[must_use]
    pub const fn with_identifier(mut self, identifier: Option<&'a str>) -> Self {
        self.identifier = identifier;
        self
    }
}

/// What [`Section::extract`] works on, and how it learns that it should stop.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct ExtractContext<'a> {
    /// The data subject.
    pub subject: &'a SubjectRef,
    /// As [`PlanContext::identifier`].
    pub identifier: Option<&'a str>,
    /// The partition to extract, as [`Section::plan`] returned it.
    pub partition: &'a Partition,
    /// When the job was requested. A source that can answer "as of" a time should use it, so a
    /// retry sees the same data.
    pub as_of: OffsetDateTime,
    /// The job the task belongs to, for idempotency keys and logs.
    pub job: JobId,
    /// The attempt this is, from 1.
    pub attempt: u32,
    /// Fires when the worker lost the task's lease or is shutting down. The task is aborted
    /// shortly after, so watching it only matters for work that outlives an abort, such as a
    /// blocking thread or a request the section wants to cancel at the remote end.
    pub cancel: CancellationToken,
}

impl<'a> ExtractContext<'a> {
    /// A context for one extract attempt.
    #[must_use]
    pub const fn new(
        subject: &'a SubjectRef,
        partition: &'a Partition,
        as_of: OffsetDateTime,
        job: JobId,
        attempt: u32,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            subject,
            identifier: None,
            partition,
            as_of,
            job,
            attempt,
            cancel,
        }
    }

    /// Sets the subject's identifier in the section's namespace.
    #[must_use]
    pub const fn with_identifier(mut self, identifier: Option<&'a str>) -> Self {
        self.identifier = identifier;
        self
    }
}

/// What [`SectionEraser::erase`] and [`SectionEraser::verify_erased`] work on.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct EraseContext<'a> {
    /// The data subject.
    pub subject: &'a SubjectRef,
    /// As [`PlanContext::identifier`].
    pub identifier: Option<&'a str>,
    /// When the erasure was requested.
    pub as_of: OffsetDateTime,
    /// The job the task belongs to, for idempotency keys and logs.
    pub job: JobId,
    /// The attempt this is, from 1.
    pub attempt: u32,
    /// As [`ExtractContext::cancel`].
    pub cancel: CancellationToken,
}

impl<'a> EraseContext<'a> {
    /// A context for one erase or verify attempt.
    #[must_use]
    pub const fn new(
        subject: &'a SubjectRef,
        as_of: OffsetDateTime,
        job: JobId,
        attempt: u32,
        cancel: CancellationToken,
    ) -> Self {
        Self {
            subject,
            identifier: None,
            as_of,
            job,
            attempt,
            cancel,
        }
    }

    /// Sets the subject's identifier in the section's namespace.
    #[must_use]
    pub const fn with_identifier(mut self, identifier: Option<&'a str>) -> Self {
        self.identifier = identifier;
        self
    }
}

/// Plain-language description of a section, shown in an export's index.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SectionInfo {
    /// What the data is for.
    pub purpose: String,
    /// The legal basis for holding it.
    pub legal_basis: String,
    /// How long it is kept.
    pub retention: String,
    /// Who receives it.
    pub recipients: String,
}

impl SectionInfo {
    /// Describes a section.
    pub fn new(
        purpose: impl Into<String>,
        legal_basis: impl Into<String>,
        retention: impl Into<String>,
        recipients: impl Into<String>,
    ) -> Self {
        Self {
            purpose: purpose.into(),
            legal_basis: legal_basis.into(),
            retention: retention.into(),
            recipients: recipients.into(),
        }
    }
}

/// Whether a section's rows appear in an export.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ExportPolicy {
    /// Rows are written to the export.
    Exported,
    /// Rows are left out, for the stated reason.
    Excluded {
        /// Why the data is not exported.
        reason: String,
    },
    /// The data is computed from other sections, so it is not exported on its own.
    Derived {
        /// Where the data is derived from.
        reason: String,
    },
}

/// What erasure does to a section.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "policy", rename_all = "snake_case")]
#[non_exhaustive]
pub enum ErasePolicy {
    /// Removed by a foreign-key cascade from another section.
    Cascade,
    /// Removed by this section's own erase task.
    Explicit,
    /// Kept, but with identifiers replaced.
    RetainedPseudonymised {
        /// Why the data is kept.
        reason: String,
    },
    /// Held outside the host's database. The engine deletes nothing there itself, but it still
    /// erases the section through its [`SectionEraser`], which must be registered (erasure fails
    /// at planning without one): `erase` has the data removed where it is held, by a call to the
    /// system that holds it, say, and `verify_erased` confirms it is gone there.
    External {
        /// Where the data is held and who handles it.
        reason: String,
    },
    /// Held by a third-party processor (payment, email, CRM), erased and verified through its
    /// API, as `External` is through its [`SectionEraser`], which must be registered. The export
    /// README names the processor, so the subject learns the data sat with a third party.
    Processor {
        /// The processor, as the subject should read it, such as `Stripe (payments)`.
        name: String,
    },
}

/// Whether a section failure may succeed on retry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SectionErrorKind {
    /// Retrying may succeed, for example after a network error.
    Transient,
    /// Retrying cannot succeed, for example a missing subject or a bad partition.
    Permanent,
    /// The source is not ready yet, for example a processor's export job still running. The
    /// task is requeued without spending an attempt, until the job's deadline (or the store's
    /// deferral limit) passes; then it fails for good.
    NotReady,
}

/// Failure raised by a section. The message is stored on the task and the job, so it must not
/// contain subject data.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{message}")]
#[non_exhaustive]
pub struct SectionError {
    /// Whether the failure is worth retrying.
    pub kind: SectionErrorKind,
    /// Human-readable description of the failure. Must not contain subject data.
    pub message: String,
    /// The earliest the source wants to be asked again, such as an HTTP `Retry-After`. The store
    /// waits at least this long, capped by its own limit, and never less than its backoff.
    pub retry_after: Option<Duration>,
}

impl SectionError {
    /// A failure that may succeed on retry.
    pub fn transient(message: impl Into<String>) -> Self {
        Self {
            kind: SectionErrorKind::Transient,
            message: message.into(),
            retry_after: None,
        }
    }

    /// A failure that retrying cannot fix.
    pub fn permanent(message: impl Into<String>) -> Self {
        Self {
            kind: SectionErrorKind::Permanent,
            message: message.into(),
            retry_after: None,
        }
    }

    /// The source is not ready yet; ask again after `retry_after`. Spends no attempt.
    pub fn not_ready(message: impl Into<String>, retry_after: Duration) -> Self {
        Self {
            kind: SectionErrorKind::NotReady,
            message: message.into(),
            retry_after: Some(retry_after),
        }
    }

    /// Sets [`SectionError::retry_after`].
    #[must_use]
    pub const fn retry_after(mut self, after: Duration) -> Self {
        self.retry_after = Some(after);
        self
    }
}

/// Receives rows produced by [`Section::extract`].
#[async_trait]
pub trait RowSink: Send {
    /// Appends one row. Rows are written in call order.
    ///
    /// # Errors
    /// A transient error when the writer behind the sink has stopped; the section must return it.
    async fn push(&mut self, row: serde_json::Value) -> Result<(), SectionError>;
}

/// A host-defined data area that the engine plans, extracts, erases and verifies.
///
/// `plan` must be deterministic for a given subject and `as_of`: a retried plan must return the
/// same partitions in the same order, because part numbers and blob keys depend on it.
#[async_trait]
pub trait Section: Send + Sync {
    /// Stable name, matching [`crate::SectionName`]. Used in blob keys and metrics labels, so it
    /// must not change.
    fn name(&self) -> &str;

    /// Describes the section for the export index.
    fn describe(&self) -> SectionInfo;

    /// Whether the section is exported.
    fn export_policy(&self) -> ExportPolicy;

    /// What erasure does to the section.
    fn erase_policy(&self) -> ErasePolicy;

    /// The longest one plan, one extract attempt, one erase batch or one verify call may take; past it
    /// the attempt fails as transient and is retried. `None`, the default, sets no limit, and a
    /// call that hangs then holds its task until the worker shuts down.
    fn timeout(&self) -> Option<Duration> {
        None
    }

    /// The class of this section's tasks that cost `cost`, overriding the runtime's light/heavy
    /// split. `None`, the default, keeps that split. Extract tasks pass their partition's
    /// estimated cost; the section's plan, erase and erasure-check tasks pass 1.
    ///
    /// Use it to put a section on workers of its own, such as one that calls a rate-limited
    /// API. Only workers whose [`crate::WorkerProfile`] claims the class run these tasks, so a
    /// class no deployed worker claims leaves the job waiting until its deadline.
    fn task_class(&self, cost: u64) -> Option<TaskClass> {
        let _ = cost;
        None
    }

    /// The namespace of the identifier this section keys its data by, such as `email`. Its
    /// plan, extract, erase and verify calls then get the job's identifier in that namespace as
    /// `identifier` in their context; a job without one fails at planning, before any section
    /// runs. `None`, the default, keys the section by [`SubjectRef::id`] alone.
    ///
    /// Must not change while jobs are in flight; its eraser uses the same namespace.
    fn namespace(&self) -> Option<Namespace> {
        None
    }

    /// Splits the subject's data into partitions. Each partition becomes one extract task.
    ///
    /// Runs in a task of its own, in the section's class (see [`Section::task_class`]), so
    /// sections plan in parallel and on the workers that run them.
    ///
    /// Called for exports only. Erasure does not plan: see [`SectionEraser::erase`] for what an
    /// eraser receives instead.
    ///
    /// # Errors
    /// The section's own failure; a permanent one fails the job without a retry.
    async fn plan(&self, cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError>;

    /// Streams the rows of `cx.partition` into `sink`. A retry starts the partition over.
    ///
    /// # Errors
    /// The section's own failure, or the error `sink` returned.
    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError>;
}

/// Erasure for a section. Kept apart from [`Section`] so a section can be exported before its
/// erasure is implemented; the registry only accepts an eraser for a section it already holds.
#[async_trait]
pub trait SectionEraser: Send + Sync {
    /// Name of the section this eraser acts on. Must equal the section's [`Section::name`].
    fn name(&self) -> &str;

    /// Sections whose erasure must finish before this one starts, by name. Each must have an
    /// eraser of its own; the registry rejects unknown names and cycles when it is built.
    fn after(&self) -> &[&str] {
        &[]
    }

    /// Erases one batch of the subject's rows and returns how many were removed. The runtime
    /// calls it until it returns `0`, each call being one short transaction.
    ///
    /// A lost lease or a failed settle replays the call after it may already have run, so it
    /// must be idempotent: a replay finds nothing left and returns `Ok(0)`, not an error.
    ///
    /// `batch` is not a partition from [`Section::plan`], which erasure never calls: every call
    /// gets the same placeholder, `bounds = {}` and `cost = 1`. The eraser chooses its own batch,
    /// for example the first thousand matching rows.
    ///
    /// # Errors
    /// The section's own failure.
    async fn erase(&self, cx: &EraseContext<'_>, batch: &Partition) -> Result<u64, SectionError>;

    /// Returns `true` when no row of `cx.subject` remains in the section.
    ///
    /// # Errors
    /// The section's own failure; `Ok(false)` is not an error but fails the verify attempt.
    async fn verify_erased(&self, cx: &EraseContext<'_>) -> Result<bool, SectionError>;
}

impl fmt::Debug for dyn Section {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Section")
            .field("name", &self.name())
            .finish()
    }
}
