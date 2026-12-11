//! The job store contract: the queue, the leases, and the job lifecycle.

use std::any::Any;
use std::time::Duration;

use async_trait::async_trait;
use time::OffsetDateTime;

use crate::artifact::NewArtifact;
use crate::deadline::{DeadlineExtension, ExtendOutcome, ExtensionReason};
use crate::id::{JobId, LeaseId, SubjectRef, TaskId, WorkerId};
use crate::keys::WrappedKey;
use crate::ledger::LedgerEntry;
use crate::model::{JobKind, JobStatus, Partition, TaskClass, TaskPhase};
use crate::namespace::SubjectIdentifiers;
use crate::placement::{Region, StoreId};
use crate::profile::WorkerProfile;

/// Outcome of [`JobStore::create_job_unless_active`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CreateOutcome {
    /// The job was created.
    Created,
    /// A queued or running job of the same kind for the same subject exists; nothing was written.
    Active(JobId),
}

/// Failure of a store operation.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum StoreError {
    /// No job has the given id.
    #[error("job {0} not found")]
    JobNotFound(JobId),
    /// A stored value does not parse back into the engine's types.
    #[error("stored value is not valid: {0}")]
    Corrupt(String),
    /// The backing database failed.
    #[error("store backend failed: {0}")]
    Backend(String),
    /// The job may not be cancelled: an erasure has frozen its subject's account, and a cancel
    /// would leave it frozen with nothing to finish it.
    #[error("job {0} cannot be cancelled")]
    NotCancellable(JobId),
    /// The job cannot change now, but can shortly: a blob sweep is still deleting its parts.
    /// Try again later.
    #[error("job {0} is busy; try again later")]
    Busy(JobId),
}

/// A job to create. Its `Plan` task is enqueued in the same transaction.
///
/// Built with [`NewJob::new`]; set the other fields on the result.
#[derive(Clone, Debug, PartialEq)]
#[non_exhaustive]
pub struct NewJob {
    /// Identifier chosen by the host.
    pub id: JobId,
    /// Export or erasure.
    pub kind: JobKind,
    /// The data subject, if the job is about one.
    pub subject: Option<SubjectRef>,
    /// The subject's identifiers in the namespaces its sections key their data by. Must hold
    /// one for every exported (or, for an erasure, erasable) section that names a
    /// [`crate::Section::namespace`], or the job fails at planning. Cleared with the subject
    /// when it is erased.
    pub identifiers: SubjectIdentifiers,
    /// Where the job's data must stay, which a [`crate::placement::Residency`] placement maps
    /// to stores. `None` for a job without one. Check it with [`crate::BlobStores::accepts`]
    /// before creating the job: a region the placement does not know fails the job when it
    /// first writes a blob.
    pub region: Option<Region>,
    /// The host's request id. Opaque to the engine.
    pub external_ref: String,
    /// Lower runs first.
    pub priority: i32,
    /// Latest acceptable completion time, if any.
    pub deadline: Option<OffsetDateTime>,
    /// When the job was requested, passed to `Section::plan`. Not a snapshot time.
    pub as_of: OffsetDateTime,
    /// Host-defined options, opaque to the engine.
    pub options: serde_json::Value,
    /// Attempts a task gets before it and its job fail.
    pub max_attempts: u32,
    /// Class of the single-task phases (`Plan`, `Assemble`, `Verify`, `Deliver`).
    pub singleton_class: TaskClass,
}

impl NewJob {
    /// The default for [`max_attempts`](Self::max_attempts).
    pub const DEFAULT_MAX_ATTEMPTS: u32 = 3;

    /// A job of `kind` about `subject`, requested at `as_of` under the host's `external_ref`,
    /// with a fresh id, no identifiers, region or deadline, priority 0, empty options (`{}`)
    /// and [`DEFAULT_MAX_ATTEMPTS`](Self::DEFAULT_MAX_ATTEMPTS).
    #[must_use]
    pub fn new(
        kind: JobKind,
        subject: Option<SubjectRef>,
        external_ref: impl Into<String>,
        as_of: OffsetDateTime,
        singleton_class: TaskClass,
    ) -> Self {
        Self {
            id: JobId::new(),
            kind,
            subject,
            identifiers: SubjectIdentifiers::new(),
            region: None,
            external_ref: external_ref.into(),
            priority: 0,
            deadline: None,
            as_of,
            options: serde_json::Value::Object(serde_json::Map::new()),
            max_attempts: Self::DEFAULT_MAX_ATTEMPTS,
            singleton_class,
        }
    }
}

/// A task a worker enqueues for the next phase.
#[derive(Clone, Debug, PartialEq)]
pub struct NewTask {
    /// Identifier chosen by the caller.
    pub id: TaskId,
    /// The phase the task belongs to.
    pub phase: TaskPhase,
    /// The class a worker must claim to run it.
    pub class: TaskClass,
    /// The section the task works on, for section-scoped phases.
    pub section: Option<String>,
    /// The partition the task works on.
    pub partition: Option<Partition>,
    /// Position of the partition within its section; numbers the extract's part.
    pub seq: u32,
    /// Erase level, from 0. A task above 0 is held until every task of the levels below it is
    /// done; extract tasks use 0.
    pub level: u32,
}

/// A blob an extract task produced.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PartRecord {
    /// The store the blob was written to.
    pub store: StoreId,
    /// Where the blob is stored.
    pub blob_key: String,
    /// Lowercase hex sha256 of the blob's bytes.
    pub sha256: String,
    /// Number of rows written.
    pub rows: u64,
    /// Size of the blob in bytes.
    pub bytes: u64,
}

/// A recorded part and its place in the job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobPart {
    /// The section it holds rows of.
    pub section: String,
    /// Position within the section, from 0.
    pub seq: u32,
    /// The blob.
    pub record: PartRecord,
}

/// What a worker reports when its task succeeds.
#[derive(Clone, Debug, PartialEq, Default)]
pub struct Completion {
    /// The blob produced, if the task writes one.
    pub part: Option<PartRecord>,
    /// Tasks for the next phase, created by the runtime (for example one extract per partition).
    pub next: Vec<NewTask>,
    /// The volumes an assemble task wrote.
    pub artifacts: Vec<NewArtifact>,
    /// The wrapped data key the job's parts are sealed with. Set only by the plan task of an
    /// export; the store keeps it on the job and hands it out with every later claim.
    pub part_key: Option<WrappedKey>,
    /// The job's identifiers after a [`crate::SubjectResolver`] added to them. Set only by a
    /// plan task; the store replaces the job's identifiers with it, unless the subject has been
    /// forgotten since.
    pub identifiers: Option<SubjectIdentifiers>,
}

/// A task handed to a worker, with the job context it needs.
#[derive(Clone, Debug, PartialEq)]
pub struct ClaimedTask {
    /// The claimed task.
    pub id: TaskId,
    /// Fencing token for this claim. Every write for the task must present it.
    pub lease: LeaseId,
    /// The job the task belongs to.
    pub job_id: JobId,
    /// The job's kind.
    pub kind: JobKind,
    /// The task's phase.
    pub phase: TaskPhase,
    /// The task's class.
    pub class: TaskClass,
    /// The section, for section-scoped phases.
    pub section: Option<String>,
    /// The partition, for extract and erase tasks.
    pub partition: Option<Partition>,
    /// Position of the partition within its section.
    pub seq: u32,
    /// Attempts made so far, including this claim.
    pub attempts: u32,
    /// The job's data subject, if any.
    pub subject: Option<SubjectRef>,
    /// The job's subject identifiers, as [`NewJob::identifiers`].
    pub identifiers: SubjectIdentifiers,
    /// The job's region, as [`NewJob::region`].
    pub region: Option<Region>,
    /// The job's as-of time.
    pub as_of: OffsetDateTime,
    /// The job's host-defined options.
    pub options: serde_json::Value,
    /// The wrapped data key the job's parts are sealed with, once its plan has completed.
    /// `None` before that, for an erasure, and for an export planned before parts were sealed.
    pub part_key: Option<WrappedKey>,
}

/// Result of extending a lease.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Heartbeat {
    /// The lease was extended; the worker keeps the task.
    Extended,
    /// The job was cancelled or failed; the worker must stop the task.
    Cancelled,
    /// The worker no longer holds the task; it must stop.
    Lost,
}

/// Whether a failure may be retried.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FailureKind {
    /// Retried with backoff until the task's attempts run out.
    Transient,
    /// Fails the task and its job at once.
    Permanent,
    /// Requeued without spending an attempt, until the deferral limit passes.
    NotReady,
}

/// Counts of what one reap pass changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct ReapReport {
    /// Expired leases returned to the queue.
    pub requeued: u64,
    /// Expired leases whose attempts ran out, failing the task and its job.
    pub failed: u64,
    /// Tasks cancelled because their job had already ended.
    pub cancelled: u64,
}

/// Sweeps of a job's working blobs after it ends. The second removes what a writer that lost its
/// lease created after the first; a stopped writer cannot outlast both.
pub const BLOB_SWEEPS: u32 = 2;

/// An ended job whose working blobs are due for a sweep.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BlobSweep {
    /// The job.
    pub job: JobId,
    /// Sweeps already recorded for it, below [`BLOB_SWEEPS`].
    pub done: u32,
}

/// Result of settling a task (completing, failing, or releasing it).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Settle {
    /// The change was written.
    Applied,
    /// The worker's lease had expired and another worker owns the task. Nothing was written.
    LeaseLost,
}

/// The most bytes of a failure message a [`JobStore`] keeps.
///
/// Section errors come from host code, and nothing stops a section from formatting a row into
/// one; a store keeps the start of the text, enough to diagnose, and no more. Keeping subject
/// data out of error messages is still the section's job.
pub const MAX_ERROR_BYTES: usize = 1024;

/// `message` cut to at most [`MAX_ERROR_BYTES`], at a character boundary, for a store to keep.
#[must_use]
pub fn error_text(message: &str) -> &str {
    if message.len() <= MAX_ERROR_BYTES {
        return message;
    }
    let mut end = MAX_ERROR_BYTES;
    while !message.is_char_boundary(end) {
        end -= 1;
    }
    &message[..end]
}

/// Snapshot of a job.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct JobRecord {
    /// The job's id.
    pub id: JobId,
    /// Export or erasure.
    pub kind: JobKind,
    /// The subject the job is for; `None` for a job without one, or once an erasure forgot it.
    pub subject: Option<SubjectRef>,
    /// Current status.
    pub status: JobStatus,
    /// The error that failed the job, if it failed.
    pub error: Option<String>,
    /// Tasks ever enqueued for the job.
    pub tasks_total: u64,
    /// Tasks that finished successfully.
    pub tasks_done: u64,
    /// When the subject must have had an answer, if the job has a deadline.
    pub deadline: Option<OffsetDateTime>,
    /// The deadline's extension, if it was extended.
    pub extension: Option<DeadlineExtension>,
}

/// One of a subject's jobs, as [`JobStore::subject_jobs`] lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SubjectJob {
    /// The job.
    pub record: JobRecord,
    /// When it was created.
    pub created_at: OffsetDateTime,
    /// When it ended; `None` while it runs.
    pub finished_at: Option<OffsetDateTime>,
}

/// An open store transaction, handed to the host while an erasure is finalised.
///
/// The host's own writes commit with the store's. It reaches the backend's transaction through
/// [`StoreTx::as_any`]; the store documents the concrete type.
pub trait StoreTx: Send {
    /// The backend's transaction, for a host that writes its own tables in it.
    fn as_any(&mut self) -> &mut dyn Any;

    /// The transaction by value, for the store that commits it.
    fn into_any(self: Box<Self>) -> Box<dyn Any>;
}

/// Durable queue of tasks and jobs.
///
/// Every call takes `now`, and lease expiry compares it with the stored deadline. Callers must
/// run within a bounded clock skew, far smaller than the lease, or a fast clock reclaims live
/// leases. Production hosts should pass the database's time or keep skew well below the lease.
///
/// The lease token, not the expiry, fences writes: an expired lease that no reap or claim has
/// taken over yet still heartbeats and settles, because no other worker can hold the task.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when the backing store fails and
/// [`StoreError::Corrupt`] when a stored value does not parse; a lost lease is a result
/// ([`Settle::LeaseLost`], [`Heartbeat::Lost`]), not an error.
#[async_trait]
pub trait JobStore: Send + Sync {
    /// Creates a job and enqueues its `Plan` task.
    async fn create_job(&self, job: NewJob, now: OffsetDateTime) -> Result<(), StoreError>;

    /// Creates `job` unless its subject already has a queued or running job of the same kind,
    /// which is then returned and nothing is written. Concurrent calls for one subject and kind
    /// create at most one job.
    ///
    /// # Errors
    /// Also [`StoreError::Corrupt`] when `job` has no subject.
    async fn create_job_unless_active(
        &self,
        job: NewJob,
        now: OffsetDateTime,
    ) -> Result<CreateOutcome, StoreError>;

    /// The newest queued or running job of `kind` for `subject`.
    async fn active_job(
        &self,
        kind: JobKind,
        subject: &SubjectRef,
    ) -> Result<Option<JobId>, StoreError>;

    /// Claims one task that `profile` can run, or returns `None` when none is available.
    /// A task whose lease expired is claimable once [`JobStore::reap`] has requeued it; that
    /// claim counts as a new attempt.
    async fn claim(
        &self,
        worker: &WorkerId,
        profile: &WorkerProfile,
        now: OffsetDateTime,
    ) -> Result<Option<ClaimedTask>, StoreError>;

    /// Extends the lease on a task the worker holds. The lease token must match the current
    /// claim; otherwise the result is [`Heartbeat::Lost`] and nothing changes.
    async fn heartbeat(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        lease: Duration,
        now: OffsetDateTime,
    ) -> Result<Heartbeat, StoreError>;

    /// Marks a task done, records its part and artifacts, and enqueues the next phase when this
    /// one has finished. Completing an export's `Assemble` ends the job: its artifacts, the
    /// `Succeeded` status and the `Deliver` task commit together, and the delivery that follows
    /// cannot change the status any more. A stale lease token yields [`Settle::LeaseLost`] and writes nothing.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when `done.next` holds a task for the wrong phase, when the task
    /// is a `Finalize` (it completes only through `complete_finalize`, in the host's
    /// transaction, so the host's writes and the completion commit together), or when a
    /// follow-up `Extract` or `Erase` task has no section, or when a task other than an
    /// export's plan records a part key. A part key on a job that already holds one is ignored:
    /// the first plan to complete fixes it.
    async fn complete(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        done: Completion,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError>;

    /// Records a failed attempt. A [`FailureKind::Transient`] failure is retried with backoff
    /// until the attempts run out; a [`FailureKind::Permanent`] one, or the last attempt, fails
    /// the task and its job at once. A [`FailureKind::NotReady`] one is requeued without
    /// spending the attempt, and fails the task and its job once it would wait past the job's
    /// deadline or the store's deferral limit. A retry waits until `not_before` if that is
    /// later than the backoff, within a store-defined cap. On a job that already ended the task is cancelled instead,
    /// except the `Deliver` task of a `Succeeded` export that was not withdrawn (its artifacts
    /// purged on request, see `end_subject_exports`): it is retried like any other task, and
    /// when it fails for good it fails alone, leaving the job `Succeeded` (the volumes exist and
    /// can be downloaded). A stale lease token yields [`Settle::LeaseLost`] and writes nothing.
    ///
    /// The store keeps at most [`MAX_ERROR_BYTES`] of `message` (see [`error_text`]): the text
    /// comes from section code, which may format a row into it, and is kept with the task and
    /// the job until they are purged.
    async fn fail(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        kind: FailureKind,
        message: &str,
        not_before: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError>;

    /// Returns a claimed task to the queue immediately, without counting the attempt. Used on
    /// shutdown. On a job that already ended the task is cancelled instead, except the `Deliver`
    /// task of a `Succeeded`, not withdrawn export, which is requeued. A stale lease token yields
    /// [`Settle::LeaseLost`] and writes nothing.
    async fn release(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError>;

    /// Repairs leases whose holder stopped heartbeating: expired leases are requeued, failed when
    /// their attempts ran out, and cancelled when their job has ended, except the `Deliver` task
    /// of a `Succeeded`, not withdrawn export, which is requeued or failed like the task of a
    /// running job.
    /// Hosts call this on a timer.
    async fn reap(&self, now: OffsetDateTime) -> Result<ReapReport, StoreError>;

    /// Cancels a job: queued tasks are cancelled, and leased tasks stop at their next heartbeat.
    /// Cancelling a job that already ended changes nothing.
    ///
    /// # Errors
    /// [`StoreError::JobNotFound`] when no job has that id; [`StoreError::NotCancellable`] for
    /// an erasure, which is created in the transaction that freezes its subject and so is
    /// never cancellable.
    async fn cancel_job(&self, job: JobId, now: OffsetDateTime) -> Result<(), StoreError>;

    /// Cancels `subject`'s export jobs that have not ended, cancels the failed ones so they are
    /// never resumed or retried, makes the artifacts of every one of them unreadable
    /// (`purged_at` set, keys dropped) and withdraws their deliveries: a queued one is cancelled,
    /// a leased one is stopped at its next heartbeat and never retried or requeued. Returns
    /// every export job of the subject, ended or not, so the caller can delete their blobs. A
    /// notification a leased delivery is already sending cannot be recalled.
    async fn end_subject_exports(
        &self,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<JobId>, StoreError>;

    /// Opens a transaction for finalising an erasure.
    async fn begin(&self) -> Result<Box<dyn StoreTx>, StoreError>;

    /// Clears the subject reference and the identifiers of every job of `subject`, and deletes
    /// its download tickets and [`Rectification`](crate::Rectification)s, inside `tx`. Returns
    /// the jobs changed.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when `tx` is not this store's transaction.
    async fn forget_subject(
        &self,
        tx: &mut dyn StoreTx,
        subject: &SubjectRef,
    ) -> Result<u64, StoreError>;

    /// Marks a `Finalize` task done and its job succeeded, inside `tx`. A stale lease token
    /// yields [`Settle::LeaseLost`] and writes nothing.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when `tx` is not this store's transaction or the task is not a
    /// `Finalize` task.
    async fn complete_finalize(
        &self,
        tx: &mut dyn StoreTx,
        task: TaskId,
        lease_id: LeaseId,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError>;

    /// Commits a transaction from [`JobStore::begin`]. Refused, and rolled back, unless
    /// [`JobStore::complete_finalize`] applied in it: the host's writes must not commit without
    /// the job's success, or the reverse.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when no finalize was applied in `tx`.
    async fn commit(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError>;

    /// Reads a job, or `None` if it does not exist.
    async fn job(&self, job: JobId) -> Result<Option<JobRecord>, StoreError>;

    /// Lists the parts a job's extract tasks recorded, ordered by section and position.
    async fn parts(&self, job: JobId) -> Result<Vec<JobPart>, StoreError>;

    /// Lists up to `limit` ended jobs due for a blob sweep: sweep `n` (from 1 to
    /// [`BLOB_SWEEPS`]) is due `n * delay` after the job finished. A job deferred by
    /// [`JobStore::defer_blob_sweep`] is skipped until its retry time.
    async fn blob_sweeps_due(
        &self,
        delay: Duration,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<BlobSweep>, StoreError>;

    /// Reserves `sweep` before its blobs are deleted, under the same lock that guards resuming
    /// and retrying the job. `false` when the job is no longer due, because it was resumed,
    /// retried or swept by another worker since it was listed; the caller then deletes nothing.
    /// Once reserved, the job never resumes from its parts, even if the delete fails and is
    /// retried.
    ///
    /// The reservation also holds the job for `hold`, until [`Self::record_blob_sweep`] or
    /// [`Self::defer_blob_sweep`] ends it: no other worker reserves the same sweep, and a retry
    /// that would write new parts under the same prefix waits. The caller must finish or abandon
    /// its delete within `hold`.
    async fn begin_blob_sweep(
        &self,
        sweep: BlobSweep,
        hold: Duration,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError>;

    /// Records that `sweep` ran. A sweep another worker already recorded changes nothing.
    async fn record_blob_sweep(
        &self,
        sweep: BlobSweep,
        now: OffsetDateTime,
    ) -> Result<(), StoreError>;

    /// Skips `sweep` for `delay` after `now`, following a failed delete, so the other due jobs
    /// are not held behind it. A sweep another worker already recorded changes nothing.
    async fn defer_blob_sweep(
        &self,
        sweep: BlobSweep,
        delay: Duration,
        now: OffsetDateTime,
    ) -> Result<(), StoreError>;

    /// Waits until new work may be available, or until `timeout`. A hint only: callers still
    /// poll.
    async fn wait_for_work(&self, timeout: Duration);

    /// Records an erased subject in the ledger, inside the finalize transaction `tx`. A subject
    /// recorded before keeps its first entry.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when `tx` is not this store's transaction.
    async fn record_erasure(
        &self,
        tx: &mut dyn StoreTx,
        entry: &LedgerEntry,
    ) -> Result<(), StoreError>;

    /// Up to `limit` ledger entries after `after`, in `(erased_at, tenant, digest)` order; from
    /// the first with `None`.
    async fn erasures(
        &self,
        after: Option<&LedgerEntry>,
        limit: u32,
    ) -> Result<Vec<LedgerEntry>, StoreError>;

    /// Deletes the ledger entries of erasures before `cutoff`, returning how many went.
    async fn sweep_erasures(&self, cutoff: OffsetDateTime) -> Result<u64, StoreError>;

    /// Extends `job`'s deadline to `until`, once, by at most two months beyond the original
    /// (Art. 12(3) GDPR), keeping `reason`. Its tasks are reordered by the new deadline. A
    /// refusal is an outcome ([`crate::check_extension`] decides it), not an error, and writes
    /// nothing.
    async fn extend_deadline(
        &self,
        job: JobId,
        until: OffsetDateTime,
        reason: &ExtensionReason,
        now: OffsetDateTime,
    ) -> Result<ExtendOutcome, StoreError>;

    /// Up to `limit` jobs not ended whose deadline is before `before`, soonest first: the
    /// requests about to run late, or already late.
    async fn due_jobs(
        &self,
        before: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<JobRecord>, StoreError>;

    /// The subject's jobs of every kind, newest first, at most `limit`. A job whose subject an
    /// erasure forgot is no longer the subject's.
    ///
    /// Provided so that stores written against 1.0 keep compiling; the default answers
    /// [`StoreError::Backend`]. The stores in this repository implement it.
    async fn subject_jobs(
        &self,
        subject: &SubjectRef,
        limit: u32,
    ) -> Result<Vec<SubjectJob>, StoreError> {
        let _ = (subject, limit);
        Err(StoreError::Backend(
            "this store cannot list a subject's jobs".to_owned(),
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn error_text_keeps_a_short_message_whole() {
        assert_eq!(error_text("timed out"), "timed out");
    }

    /// Pins the cut at a character boundary: a multi-byte character straddling the limit is
    /// dropped whole rather than split.
    #[test]
    fn error_text_cuts_at_a_character_boundary() {
        let message = format!("{}é tail", "a".repeat(MAX_ERROR_BYTES - 1));
        let kept = error_text(&message);
        assert_eq!(kept.len(), MAX_ERROR_BYTES - 1);
        assert!(kept.chars().all(|c| c == 'a'));
    }
}
