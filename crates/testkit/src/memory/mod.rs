//! In-memory stores, for host tests that run the engine without Postgres or a bucket.
//!
//! [`MemoryStore`] implements [`JobStore`], [`TicketStore`](tabula_core::TicketStore),
//! [`ArtifactStore`](tabula_core::ArtifactStore) and
//! [`RestrictionStore`](tabula_core::RestrictionStore) with the semantics `tabula-store-pg` has:
//! the same phase transitions, leases, retries, deferrals, erase levels, blob sweeps, purges,
//! tickets, erasure ledger, deadlines, restrictions and audit trail
//! ([`tabula_core::AuditStore`]), and the section catalog ([`tabula_core::SectionCatalog`]).
//! [`MemoryBlobStore`] implements [`tabula_core::BlobStore`].
//!
//! Every call holds one lock for its whole effect, so calls are serialisable, as the Postgres
//! store's transactions are. Nothing survives the process, and nothing is shared between two
//! stores: workers that should share a queue share one `Arc<MemoryStore>`.

mod artifacts;
mod audit;
mod blob;
mod catalog;
mod holds;
mod outbox;
mod rectifications;
mod restrictions;

use std::any::Any;
use std::collections::{BTreeMap, HashMap};
use std::num::NonZeroU32;
use std::sync::atomic::AtomicBool;
use std::sync::{Arc, Mutex, MutexGuard};
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    BLOB_SWEEPS, BlobSweep, ClaimedTask, Completion, CreateOutcome, DeadlineExtension,
    ExtendOutcome, ExtensionReason, FailureKind, Heartbeat, JobId, JobKind, JobPart, JobRecord,
    JobStatus, JobStore, LeaseId, LedgerEntry, NewJob, PartRecord, Partition, ReapReport, Region,
    Settle, StoreError, StoreTx, SubjectIdentifiers, SubjectJob, SubjectRef, TaskClass, TaskId,
    TaskPhase, TaskStatus, TenantId, WorkerId, WorkerProfile, WrappedKey, check_extension,
    next_phase,
};
use time::OffsetDateTime;
use tokio::sync::Notify;
use uuid::Uuid;

pub use blob::MemoryBlobStore;
pub use holds::MemoryHoldTx;
pub use rectifications::MemoryNoticeTx;
pub use restrictions::MemoryRestrictionTx;

use artifacts::Artifact;

/// Tuning for [`MemoryStore`], with the meaning and defaults of `tabula_store_pg::PgStoreConfig`.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct MemoryStoreConfig {
    /// Most tasks of one job leased at once, so one job cannot take every worker.
    pub max_in_flight_per_job: NonZeroU32,
    /// Delay before the first retry; doubles per attempt.
    pub retry_base: Duration,
    /// Longest retry delay.
    pub retry_max: Duration,
    /// Longest wait a section's retry hint can ask for.
    pub retry_after_max: Duration,
    /// How long after its creation a job without a deadline may keep deferring tasks whose
    /// source is not ready; a job with a deadline defers until the deadline instead.
    pub max_defer: Duration,
}

impl Default for MemoryStoreConfig {
    fn default() -> Self {
        Self {
            max_in_flight_per_job: NonZeroU32::new(8).unwrap_or(NonZeroU32::MIN),
            retry_base: Duration::from_secs(1),
            retry_max: Duration::from_secs(300),
            retry_after_max: Duration::from_hours(1),
            max_defer: Duration::from_hours(7 * 24),
        }
    }
}

/// The job, task, artifact, ticket and restriction stores, in memory. See the [module docs](self).
///
/// Thread-safe: share it behind an `Arc`.
#[derive(Debug)]
pub struct MemoryStore {
    state: Arc<Mutex<State>>,
    config: MemoryStoreConfig,
    /// Tells a transaction from [`JobStore::begin`] apart from another store's.
    id: Uuid,
    work: Notify,
    /// Woken when an audit event is recorded.
    events: Notify,
    /// Held by the orphan sweep's lock.
    orphans: Arc<AtomicBool>,
}

impl Default for MemoryStore {
    fn default() -> Self {
        Self::new(MemoryStoreConfig::default())
    }
}

impl MemoryStore {
    /// An empty store.
    #[must_use]
    pub fn new(config: MemoryStoreConfig) -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            config,
            id: Uuid::new_v4(),
            work: Notify::new(),
            events: Notify::new(),
            orphans: Arc::new(AtomicBool::new(false)),
        }
    }

    fn lock(&self) -> Result<MutexGuard<'_, State>, StoreError> {
        self.state
            .lock()
            .map_err(|_| StoreError::Backend("the memory store's lock is poisoned".to_owned()))
    }

    fn backoff(&self, attempts: u32) -> Duration {
        let exp = attempts.saturating_sub(1).min(20);
        self.config
            .retry_base
            .saturating_mul(1u32 << exp)
            .min(self.config.retry_max)
    }

    /// A section's retry hint, capped at `retry_after_max` from `now`.
    fn hinted(
        &self,
        not_before: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> Result<Option<OffsetDateTime>, StoreError> {
        let cap = expires(now, self.config.retry_after_max)?;
        Ok(not_before.map(|at| at.clamp(now, cap)))
    }

    /// Requeues a task whose source is not ready, giving back the attempt its claim took, or
    /// fails it once the wait would pass the job's deadline or `max_defer` after its creation.
    fn defer(
        &self,
        state: &mut State,
        task: TaskId,
        message: &str,
        not_before: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        let retry_at = match self.hinted(not_before, now)? {
            Some(at) => at,
            None => expires(now, self.config.retry_base)?,
        };
        let job = state.job_of(task)?;
        let limit = match job.deadline {
            Some(deadline) => deadline,
            None => expires(job.created_at, self.config.max_defer)?,
        };
        if retry_at > limit {
            let message = format!("{message} (still not ready at the job's deferral limit)");
            state.fail_final(task, tabula_core::error_text(&message), now);
            return Ok(());
        }
        state.requeue(task, Some(message), retry_at);
        let row = state.task_mut(task)?;
        row.attempts = row.attempts.saturating_sub(1);
        row.deferrals += 1;
        Ok(())
    }

    fn own_tx<'a>(&self, tx: &'a mut dyn StoreTx) -> Result<&'a mut MemoryTx, StoreError> {
        tx.as_any()
            .downcast_mut::<MemoryTx>()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))
    }
}

/// A transaction from [`MemoryStore`]'s [`JobStore::begin`]. Its changes apply together when it
/// commits, and not at all when it is dropped.
pub struct MemoryTx {
    store: Uuid,
    forget: Vec<SubjectRef>,
    erasures: Vec<LedgerEntry>,
    finalize: Option<(TaskId, LeaseId, OffsetDateTime)>,
    hooks: Vec<Box<dyn FnOnce() + Send>>,
}

impl MemoryTx {
    /// Runs `write` when the transaction commits, after the store's own changes, and never if
    /// it does not: a host's stand-in for its own writes in the finalize transaction.
    pub fn on_commit(&mut self, write: impl FnOnce() + Send + 'static) {
        self.hooks.push(Box::new(write));
    }
}

impl std::fmt::Debug for MemoryTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryTx")
            .field("finalize", &self.finalize.map(|(task, ..)| task))
            .field("hooks", &self.hooks.len())
            .finish_non_exhaustive()
    }
}

impl StoreTx for MemoryTx {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

#[derive(Debug, Default)]
struct State {
    jobs: BTreeMap<JobId, Job>,
    tasks: BTreeMap<TaskId, Task>,
    parts: HashMap<TaskId, PartRecord>,
    artifacts: BTreeMap<tabula_core::ArtifactId, Artifact>,
    tickets: HashMap<String, artifacts::StoredTicket>,
    /// The erasure ledger, keyed by `(erased_at, tenant, digest)` so it lists in order.
    ledger: BTreeMap<(OffsetDateTime, String, String), LedgerEntry>,
    restrictions: BTreeMap<tabula_core::RestrictionId, tabula_core::Restriction>,
    /// Each restriction's position in the change feed, and the last position handed out.
    restriction_revs: HashMap<tabula_core::RestrictionId, i64>,
    restriction_rev: i64,
    /// The audit trail, in order; `audit_swept` events before it were swept.
    audit: Vec<tabula_core::AuditEvent>,
    audit_swept: u64,
    /// The outbox: each endpoint's cursor (the last `seq` it moved past), the endpoints whose
    /// cursor is held, and deferred deliveries by endpoint and `seq`.
    cursors: HashMap<String, u64>,
    held_endpoints: std::collections::HashSet<String>,
    retries: BTreeMap<(String, u64), outbox::Deferred>,
    /// The section catalog, by name.
    sections: BTreeMap<String, tabula_core::CatalogEntry>,
    /// Legal holds, by id, and the sections each erasure left for them, by job.
    holds: BTreeMap<tabula_core::HoldId, tabula_core::LegalHold>,
    exemptions: BTreeMap<JobId, Vec<tabula_core::Exemption>>,
    /// Rectifications and recipient notices, by id.
    rectifications: BTreeMap<tabula_core::RectificationId, tabula_core::Rectification>,
    notices: BTreeMap<tabula_core::NoticeId, tabula_core::Notice>,
}

#[derive(Debug)]
struct Job {
    kind: JobKind,
    tenant: TenantId,
    subject: Option<String>,
    identifiers: SubjectIdentifiers,
    region: Option<Region>,
    status: JobStatus,
    error: Option<String>,
    priority: i32,
    deadline: Option<OffsetDateTime>,
    extension: Option<DeadlineExtension>,
    as_of: OffsetDateTime,
    options: serde_json::Value,
    singleton_class: TaskClass,
    max_attempts: u32,
    created_at: OffsetDateTime,
    finished_at: Option<OffsetDateTime>,
    tasks_total: u64,
    tasks_done: u64,
    in_flight: u32,
    part_key: Option<WrappedKey>,
    delivery_withdrawn: bool,
    blob_sweeps: u32,
    blob_sweep_retry_at: Option<OffsetDateTime>,
    blob_sweep_until: Option<OffsetDateTime>,
}

impl Job {
    fn subject_ref(&self) -> Result<Option<SubjectRef>, StoreError> {
        self.subject
            .as_ref()
            .map(|id| SubjectRef::in_tenant(self.tenant.clone(), id.clone()).map_err(corrupt))
            .transpose()
    }

    fn is(&self, subject: &SubjectRef) -> bool {
        self.tenant == *subject.tenant() && self.subject.as_deref() == Some(subject.id())
    }

    fn record(&self, id: JobId) -> JobRecord {
        JobRecord {
            id,
            kind: self.kind,
            subject: self
                .subject
                .as_ref()
                .and_then(|id| SubjectRef::in_tenant(self.tenant.clone(), id.clone()).ok()),
            status: self.status,
            error: self.error.clone(),
            tasks_total: self.tasks_total,
            tasks_done: self.tasks_done,
            deadline: self.deadline,
            extension: self.extension.clone(),
        }
    }

    fn active(&self) -> bool {
        matches!(self.status, JobStatus::Queued | JobStatus::Running)
    }

    /// Whether a task of `phase` may still run. An export's delivery outlives its job, until
    /// the export is withdrawn.
    fn runs(&self, phase: TaskPhase) -> bool {
        self.active()
            || (self.status == JobStatus::Succeeded
                && phase == TaskPhase::Deliver
                && !self.delivery_withdrawn)
    }
}

#[derive(Debug)]
struct Task {
    job: JobId,
    phase: TaskPhase,
    class: TaskClass,
    section: Option<String>,
    partition: Option<Partition>,
    seq: u32,
    level: u32,
    cost: u64,
    status: TaskStatus,
    held: bool,
    lease: Option<LeaseId>,
    lease_expires_at: Option<OffsetDateTime>,
    attempts: u32,
    max_attempts: u32,
    deferrals: u32,
    priority: i32,
    deadline: Option<OffsetDateTime>,
    available_at: OffsetDateTime,
    last_error: Option<String>,
}

impl Task {
    fn owned_by(&self, lease: LeaseId) -> bool {
        self.status == TaskStatus::Leased && self.lease == Some(lease)
    }

    fn outstanding(&self) -> bool {
        matches!(self.status, TaskStatus::Queued | TaskStatus::Leased)
    }
}

/// A task to insert.
struct TaskRow<'a> {
    id: TaskId,
    phase: TaskPhase,
    class: &'a TaskClass,
    section: Option<&'a str>,
    partition: Option<&'a Partition>,
    seq: u32,
    level: u32,
}

impl State {
    fn job(&self, job: JobId) -> Result<&Job, StoreError> {
        self.jobs.get(&job).ok_or(StoreError::JobNotFound(job))
    }

    fn job_mut(&mut self, job: JobId) -> Result<&mut Job, StoreError> {
        self.jobs.get_mut(&job).ok_or(StoreError::JobNotFound(job))
    }

    fn task_mut(&mut self, task: TaskId) -> Result<&mut Task, StoreError> {
        self.tasks
            .get_mut(&task)
            .ok_or_else(|| corrupt("a task vanished"))
    }

    fn job_of(&self, task: TaskId) -> Result<&Job, StoreError> {
        let job = self
            .tasks
            .get(&task)
            .ok_or_else(|| corrupt("a task vanished"))?
            .job;
        self.job(job)
    }

    /// The task held under `lease`, with whether it may still run; `None` when the lease is
    /// stale.
    fn owned(&self, task: TaskId, lease: LeaseId) -> Option<(JobId, TaskPhase, bool)> {
        let row = self.tasks.get(&task).filter(|t| t.owned_by(lease))?;
        let job = self.jobs.get(&row.job)?;
        Some((row.job, row.phase, job.runs(row.phase)))
    }

    fn insert_job(&mut self, job: NewJob, now: OffsetDateTime) -> Result<(), StoreError> {
        if self.jobs.contains_key(&job.id) {
            return Err(StoreError::Backend(format!(
                "job {} already exists",
                job.id
            )));
        }
        let (tenant, subject) = match job.subject {
            Some(subject) => (subject.tenant().clone(), Some(subject.id().to_owned())),
            None => (TenantId::default(), None),
        };
        self.jobs.insert(
            job.id,
            Job {
                kind: job.kind,
                tenant,
                subject,
                identifiers: job.identifiers,
                region: job.region,
                status: JobStatus::Queued,
                error: None,
                priority: job.priority,
                deadline: job.deadline,
                extension: None,
                as_of: job.as_of,
                options: job.options,
                singleton_class: job.singleton_class.clone(),
                max_attempts: job.max_attempts.max(1),
                created_at: now,
                finished_at: None,
                tasks_total: 1,
                tasks_done: 0,
                in_flight: 0,
                part_key: None,
                delivery_withdrawn: false,
                blob_sweeps: 0,
                blob_sweep_retry_at: None,
                blob_sweep_until: None,
            },
        );
        let plan = TaskRow {
            id: TaskId::new(),
            phase: TaskPhase::Plan,
            class: &job.singleton_class,
            section: None,
            partition: None,
            seq: 0,
            level: 0,
        };
        self.insert_task(job.id, &plan, now)?;
        Ok(())
    }

    /// Inserts a queued task. A second task for the same singleton phase, or for the same
    /// fan-out slot `(phase, section, seq)`, is skipped; a reused id is an error. Returns
    /// whether a task was inserted.
    fn insert_task(
        &mut self,
        job: JobId,
        row: &TaskRow<'_>,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        if self.tasks.contains_key(&row.id) {
            return Err(StoreError::Backend(format!(
                "task {} already exists",
                row.id
            )));
        }
        let singleton = row.phase.is_singleton();
        let taken = self.tasks.values().any(|t| {
            t.job == job
                && t.phase == row.phase
                && (singleton || (t.section.as_deref() == row.section && t.seq == row.seq))
        });
        if taken {
            return Ok(false);
        }
        let ctx = self.job(job)?;
        let task = Task {
            job,
            phase: row.phase,
            class: row.class.clone(),
            section: row.section.map(str::to_owned),
            partition: row.partition.cloned(),
            seq: row.seq,
            level: if singleton { 0 } else { row.level },
            cost: row.partition.map_or(0, |p| p.cost),
            status: TaskStatus::Queued,
            held: !singleton && row.level > 0,
            lease: None,
            lease_expires_at: None,
            attempts: 0,
            max_attempts: ctx.max_attempts,
            deferrals: 0,
            priority: ctx.priority,
            deadline: ctx.deadline,
            available_at: now,
            last_error: None,
        };
        self.tasks.insert(row.id, task);
        Ok(true)
    }

    /// Moves the job on once nothing of it is outstanding: releases the next held erase level,
    /// enqueues the next singleton phase, skips a fan-out phase that planned no tasks, or marks
    /// the job succeeded. An export succeeds when its assembly finishes, together with
    /// enqueueing its delivery. Returns whether a task became available.
    fn advance(
        &mut self,
        job: JobId,
        finished: TaskPhase,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        let outstanding = self
            .tasks
            .values()
            .any(|t| t.job == job && t.outstanding() && !t.held);
        if outstanding {
            return Ok(false);
        }
        let lowest = self
            .tasks
            .values()
            .filter(|t| t.job == job && t.held && t.status == TaskStatus::Queued)
            .map(|t| t.level)
            .min();
        if let Some(level) = lowest {
            for task in self.tasks.values_mut().filter(|t| {
                t.job == job && t.held && t.status == TaskStatus::Queued && t.level == level
            }) {
                task.held = false;
                task.available_at = now;
            }
            return Ok(true);
        }
        let (kind, class) = {
            let ctx = self.job(job)?;
            (ctx.kind, ctx.singleton_class.clone())
        };
        if finished == TaskPhase::Assemble || next_phase(kind, finished).is_none() {
            self.succeed(job, now)?;
        }
        let mut phase = finished;
        loop {
            match next_phase(kind, phase) {
                None => return Ok(false),
                Some(next) if next.is_singleton() => {
                    let row = TaskRow {
                        id: TaskId::new(),
                        phase: next,
                        class: &class,
                        section: None,
                        partition: None,
                        seq: 0,
                        level: 0,
                    };
                    let inserted = self.insert_task(job, &row, now)?;
                    if inserted {
                        self.job_mut(job)?.tasks_total += 1;
                    }
                    return Ok(inserted);
                }
                Some(next) => phase = next,
            }
        }
    }

    fn succeed(&mut self, job: JobId, now: OffsetDateTime) -> Result<(), StoreError> {
        let job = self.job_mut(job)?;
        job.status = JobStatus::Succeeded;
        job.finished_at.get_or_insert(now);
        Ok(())
    }

    /// Fails a leased task for good, fails its job and cancels the job's queued tasks. A
    /// delivery that fails leaves its job succeeded.
    fn fail_final(&mut self, task: TaskId, message: &str, now: OffsetDateTime) {
        let Some(row) = self.tasks.get_mut(&task) else {
            return;
        };
        row.status = TaskStatus::Failed;
        row.lease = None;
        row.lease_expires_at = None;
        row.last_error = Some(message.to_owned());
        let job_id = row.job;
        if let Some(job) = self.jobs.get_mut(&job_id) {
            job.in_flight = job.in_flight.saturating_sub(1);
            if job.active() {
                job.status = JobStatus::Failed;
                job.error = Some(message.to_owned());
                job.finished_at = Some(now);
            }
        }
        self.cancel_queued(job_id);
    }

    fn cancel_queued(&mut self, job: JobId) {
        for task in self
            .tasks
            .values_mut()
            .filter(|t| t.job == job && t.status == TaskStatus::Queued)
        {
            task.status = TaskStatus::Cancelled;
        }
    }

    fn release_slot(&mut self, job: JobId) {
        if let Some(job) = self.jobs.get_mut(&job) {
            job.in_flight = job.in_flight.saturating_sub(1);
        }
    }

    fn clear_lease(&mut self, task: TaskId, status: TaskStatus) -> Option<JobId> {
        let row = self.tasks.get_mut(&task)?;
        row.status = status;
        row.lease = None;
        row.lease_expires_at = None;
        Some(row.job)
    }

    /// Cancels a leased task of an ended job and frees its slot.
    fn cancel_leased(&mut self, task: TaskId) {
        if let Some(job) = self.clear_lease(task, TaskStatus::Cancelled) {
            self.release_slot(job);
        }
    }

    /// Returns a leased task to the queue and frees its slot.
    fn requeue(&mut self, task: TaskId, error: Option<&str>, available_at: OffsetDateTime) {
        if let Some(job) = self.clear_lease(task, TaskStatus::Queued) {
            if let Some(row) = self.tasks.get_mut(&task) {
                if let Some(error) = error {
                    row.last_error = Some(error.to_owned());
                }
                row.available_at = available_at;
            }
            self.release_slot(job);
        }
    }

    fn cancel_job(&mut self, job: JobId, now: OffsetDateTime) -> Result<(), StoreError> {
        let row = self.job_mut(job)?;
        if row.kind == JobKind::Erase {
            return Err(StoreError::NotCancellable(job));
        }
        if !row.status.is_terminal() {
            row.status = JobStatus::Cancelled;
            row.finished_at = Some(now);
            self.cancel_queued(job);
        }
        Ok(())
    }

    fn complete(
        &mut self,
        task: TaskId,
        lease: LeaseId,
        done: Completion,
        now: OffsetDateTime,
    ) -> Result<(Settle, bool), StoreError> {
        let Some((job, phase, runs)) = self.owned(task, lease) else {
            return Ok((Settle::LeaseLost, false));
        };
        // A job cancelled while its volumes were written must not end up with artifacts: the
        // worker is told the lease is gone, so it deletes them.
        if !runs && !done.artifacts.is_empty() {
            self.cancel_leased(task);
            return Ok((Settle::LeaseLost, false));
        }
        check_completion(self.job(job)?.kind, phase, &done)?;
        self.insert_artifacts(job, &done.artifacts)?;
        if let Some(key) = done.part_key {
            self.job_mut(job)?.part_key.get_or_insert(key);
        }
        if let Some(identifiers) = done.identifiers {
            let job = self.job_mut(job)?;
            // A subject forgotten since keeps none.
            if job.subject.is_some() {
                job.identifiers = identifiers;
            }
        }
        if let Some(part) = done.part {
            self.parts.insert(task, part);
        }
        self.clear_lease(task, TaskStatus::Done);
        let mut enqueued = 0u64;
        if runs {
            for next in &done.next {
                let row = TaskRow {
                    id: next.id,
                    phase: next.phase,
                    class: &next.class,
                    section: next.section.as_deref(),
                    partition: next.partition.as_ref(),
                    seq: next.seq,
                    level: next.level,
                };
                if self.insert_task(job, &row, now)? {
                    enqueued += 1;
                }
            }
        }
        let ctx = self.job_mut(job)?;
        ctx.tasks_done += 1;
        ctx.tasks_total += enqueued;
        ctx.in_flight = ctx.in_flight.saturating_sub(1);
        let advanced = runs && self.advance(job, phase, now)?;
        Ok((Settle::Applied, enqueued > 0 || advanced))
    }

    fn end_subject_exports(&mut self, subject: &SubjectRef, now: OffsetDateTime) -> Vec<JobId> {
        self.withdraw_failed_exports(subject);
        let jobs: Vec<JobId> = self
            .jobs
            .iter()
            .filter(|(_, j)| j.kind == JobKind::Export && j.is(subject))
            .map(|(id, _)| *id)
            .collect();
        for job in &jobs {
            if let Some(row) = self.jobs.get_mut(job)
                && !row.status.is_terminal()
            {
                row.status = JobStatus::Cancelled;
                row.finished_at = Some(now);
                self.cancel_queued(*job);
            }
            self.purge_artifacts(*job, now);
        }
        jobs
    }

    /// Cancels `subject`'s failed exports, so none is resumed or retried.
    fn withdraw_failed_exports(&mut self, subject: &SubjectRef) {
        for job in self
            .jobs
            .values_mut()
            .filter(|j| j.kind == JobKind::Export && j.is(subject) && j.status == JobStatus::Failed)
        {
            job.status = JobStatus::Cancelled;
        }
    }

    fn claim(
        &mut self,
        worker: &WorkerId,
        profile: &WorkerProfile,
        cap: u32,
        now: OffsetDateTime,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        let _ = worker;
        let pick = self
            .tasks
            .iter()
            .filter(|(_, t)| {
                t.status == TaskStatus::Queued
                    && !t.held
                    && t.available_at <= now
                    && profile.classes.contains(&t.class)
                    && t.cost <= profile.max_task_cost
                    && self
                        .jobs
                        .get(&t.job)
                        .is_some_and(|j| j.in_flight < cap && j.runs(t.phase))
            })
            .min_by_key(|(id, t)| (t.priority, t.deadline.is_none(), t.deadline, **id))
            .map(|(id, _)| *id);
        let Some(id) = pick else {
            return Ok(None);
        };
        let lease = LeaseId::new();
        let expires_at = expires(now, profile.lease)?;
        let task = self.task_mut(id)?;
        task.status = TaskStatus::Leased;
        task.lease = Some(lease);
        task.lease_expires_at = Some(expires_at);
        task.attempts += 1;
        let job_id = task.job;
        let job = self.job_mut(job_id)?;
        job.in_flight += 1;
        if job.status == JobStatus::Queued {
            job.status = JobStatus::Running;
        }
        let job = self.job(job_id)?;
        let task = &self.tasks[&id];
        Ok(Some(ClaimedTask {
            id,
            lease,
            job_id,
            kind: job.kind,
            phase: task.phase,
            class: task.class.clone(),
            section: task.section.clone(),
            partition: task.partition.clone(),
            seq: task.seq,
            attempts: task.attempts,
            subject: job.subject_ref()?,
            identifiers: job.identifiers.clone(),
            region: job.region.clone(),
            as_of: job.as_of,
            options: job.options.clone(),
            part_key: job.part_key.clone(),
        }))
    }

    fn reap(&mut self, now: OffsetDateTime) -> ReapReport {
        let mut report = ReapReport::default();
        // Queued tasks of an ended job, which the claim can never take.
        let stranded: Vec<TaskId> = self
            .tasks
            .iter()
            .filter(|(_, t)| {
                t.status == TaskStatus::Queued
                    && self.jobs.get(&t.job).is_some_and(|j| !j.runs(t.phase))
            })
            .map(|(id, _)| *id)
            .collect();
        for id in stranded {
            self.clear_lease(id, TaskStatus::Cancelled);
            report.cancelled += 1;
        }
        let expired: Vec<TaskId> = self
            .tasks
            .iter()
            .filter(|(_, t)| {
                t.status == TaskStatus::Leased && t.lease_expires_at.is_some_and(|at| at < now)
            })
            .map(|(id, _)| *id)
            .collect();
        for id in expired {
            let task = &self.tasks[&id];
            let runs = self.jobs.get(&task.job).is_some_and(|j| j.runs(task.phase));
            if !runs {
                self.cancel_leased(id);
                report.cancelled += 1;
            } else if task.attempts >= task.max_attempts {
                self.fail_final(id, "lease expired on the last attempt", now);
                report.failed += 1;
            } else {
                self.requeue(id, None, now);
                report.requeued += 1;
            }
        }
        report
    }
}

/// Rejects completions the Postgres store rejects, with the same reasons.
fn check_completion(kind: JobKind, phase: TaskPhase, done: &Completion) -> Result<(), StoreError> {
    if phase == TaskPhase::Finalize {
        return Err(corrupt(
            "a finalize task completes through complete_finalize",
        ));
    }
    if let Some(bad) = done
        .next
        .iter()
        .find(|t| next_phase(kind, phase) != Some(t.phase) || t.phase.is_singleton())
    {
        return Err(corrupt(format!(
            "a {} task cannot enqueue a {} task",
            phase.as_str(),
            bad.phase.as_str()
        )));
    }
    if let Some(bad) = done.next.iter().find(|t| t.section.is_none()) {
        return Err(corrupt(format!(
            "a {} task must name a section",
            bad.phase.as_str()
        )));
    }
    if done.part_key.is_some() && (phase != TaskPhase::Plan || kind != JobKind::Export) {
        return Err(corrupt(format!(
            "a {} task cannot record a part key",
            phase.as_str()
        )));
    }
    if done.identifiers.is_some() && phase != TaskPhase::Plan {
        return Err(corrupt(format!(
            "a {} task cannot record identifiers",
            phase.as_str()
        )));
    }
    if phase != TaskPhase::Assemble && !done.artifacts.is_empty() {
        return Err(corrupt(format!(
            "a {} task cannot record artifacts",
            phase.as_str()
        )));
    }
    Ok(())
}

fn corrupt(what: impl std::fmt::Display) -> StoreError {
    StoreError::Corrupt(what.to_string())
}

/// `now + span`, or an error when it is too long to represent.
fn expires(now: OffsetDateTime, span: Duration) -> Result<OffsetDateTime, StoreError> {
    time::Duration::try_from(span)
        .ok()
        .and_then(|d| now.checked_add(d))
        .ok_or_else(|| corrupt("lease or backoff is too long to represent"))
}

#[async_trait]
impl JobStore for MemoryStore {
    async fn create_job(&self, job: NewJob, now: OffsetDateTime) -> Result<(), StoreError> {
        self.lock_at(now)?.insert_job(job, now)?;
        self.work.notify_waiters();
        Ok(())
    }

    async fn create_job_unless_active(
        &self,
        job: NewJob,
        now: OffsetDateTime,
    ) -> Result<CreateOutcome, StoreError> {
        let subject = job.subject.clone().ok_or_else(|| {
            corrupt("a job without a subject cannot be checked for an active one")
        })?;
        {
            let mut state = self.lock_at(now)?;
            let active = state
                .jobs
                .iter()
                .find(|(_, j)| j.kind == job.kind && j.is(&subject) && j.active())
                .map(|(id, _)| *id);
            if let Some(id) = active {
                return Ok(CreateOutcome::Active(id));
            }
            state.insert_job(job, now)?;
        }
        self.work.notify_waiters();
        Ok(CreateOutcome::Created)
    }

    async fn active_job(
        &self,
        kind: JobKind,
        subject: &SubjectRef,
    ) -> Result<Option<JobId>, StoreError> {
        Ok(self
            .lock()?
            .jobs
            .iter()
            .filter(|(_, j)| j.kind == kind && j.is(subject) && j.active())
            .max_by_key(|(id, j)| (j.created_at, **id))
            .map(|(id, _)| *id))
    }

    async fn claim(
        &self,
        worker: &WorkerId,
        profile: &WorkerProfile,
        now: OffsetDateTime,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        let cap = self.config.max_in_flight_per_job.get();
        self.lock_at(now)?.claim(worker, profile, cap, now)
    }

    async fn heartbeat(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        lease: Duration,
        now: OffsetDateTime,
    ) -> Result<Heartbeat, StoreError> {
        let mut state = self.lock()?;
        Ok(match state.owned(task, lease_id) {
            Some((_, _, false)) => {
                state.cancel_leased(task);
                Heartbeat::Cancelled
            }
            Some(_) => {
                state.task_mut(task)?.lease_expires_at = Some(expires(now, lease)?);
                Heartbeat::Extended
            }
            None => Heartbeat::Lost,
        })
    }

    async fn complete(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        done: Completion,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        let (settle, wake) = self.lock_at(now)?.complete(task, lease_id, done, now)?;
        if wake {
            self.work.notify_waiters();
        }
        Ok(settle)
    }

    async fn fail(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        kind: FailureKind,
        message: &str,
        not_before: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        let message = tabula_core::error_text(message);
        let mut state = self.lock_at(now)?;
        let Some((_, _, runs)) = state.owned(task, lease_id) else {
            return Ok(Settle::LeaseLost);
        };
        let attempts = state.tasks[&task].attempts;
        let max_attempts = state.tasks[&task].max_attempts;
        if !runs {
            state.cancel_leased(task);
        } else if kind == FailureKind::NotReady {
            self.defer(&mut state, task, message, not_before, now)?;
        } else if kind == FailureKind::Permanent || attempts >= max_attempts {
            state.fail_final(task, message, now);
        } else {
            let backoff = expires(now, self.backoff(attempts))?;
            let retry_at = backoff.max(self.hinted(not_before, now)?.unwrap_or(backoff));
            state.requeue(task, Some(message), retry_at);
        }
        Ok(Settle::Applied)
    }

    async fn release(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        {
            let mut state = self.lock_at(now)?;
            let Some((_, _, runs)) = state.owned(task, lease_id) else {
                return Ok(Settle::LeaseLost);
            };
            if !runs {
                state.cancel_leased(task);
                return Ok(Settle::Applied);
            }
            state.requeue(task, None, now);
            let row = state.task_mut(task)?;
            row.attempts = row.attempts.saturating_sub(1);
        }
        self.work.notify_waiters();
        Ok(Settle::Applied)
    }

    async fn reap(&self, now: OffsetDateTime) -> Result<ReapReport, StoreError> {
        let report = self.lock_at(now)?.reap(now);
        if report.requeued > 0 {
            self.work.notify_waiters();
        }
        Ok(report)
    }

    async fn cancel_job(&self, job: JobId, now: OffsetDateTime) -> Result<(), StoreError> {
        self.lock_at(now)?.cancel_job(job, now)
    }

    async fn end_subject_exports(
        &self,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<JobId>, StoreError> {
        Ok(self.lock_at(now)?.end_subject_exports(subject, now))
    }

    async fn begin(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        Ok(Box::new(MemoryTx {
            store: self.id,
            forget: Vec::new(),
            erasures: Vec::new(),
            finalize: None,
            hooks: Vec::new(),
        }))
    }

    async fn forget_subject(
        &self,
        tx: &mut dyn StoreTx,
        subject: &SubjectRef,
    ) -> Result<u64, StoreError> {
        let tx = self.own_tx(tx)?;
        let changed = self.lock()?.jobs.values().filter(|j| j.is(subject)).count();
        tx.forget.push(subject.clone());
        Ok(u64::try_from(changed).unwrap_or(u64::MAX))
    }

    async fn complete_finalize(
        &self,
        tx: &mut dyn StoreTx,
        task: TaskId,
        lease_id: LeaseId,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        let tx = self.own_tx(tx)?;
        let state = self.lock()?;
        let Some((_, phase, true)) = state.owned(task, lease_id) else {
            return Ok(Settle::LeaseLost);
        };
        if phase != TaskPhase::Finalize {
            return Err(corrupt(format!(
                "a {} task cannot be finalized",
                phase.as_str()
            )));
        }
        tx.finalize = Some((task, lease_id, now));
        Ok(Settle::Applied)
    }

    async fn commit(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let tx = tx
            .into_any()
            .downcast::<MemoryTx>()
            .ok()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))?;
        let Some((task, lease, now)) = tx.finalize else {
            return Err(corrupt(
                "a finalize transaction must complete its task before it commits",
            ));
        };
        {
            let mut state = self.lock_at(now)?;
            // Postgres holds the task's lock from `complete_finalize` to the commit; here the
            // lease is checked again instead, and a commit that lost it applies nothing.
            let Some((job, _, true)) = state.owned(task, lease) else {
                return Err(StoreError::Backend(
                    "the finalize task's lease was lost before the commit".to_owned(),
                ));
            };
            for entry in tx.erasures {
                let recorded = state
                    .ledger
                    .values()
                    .any(|e| e.tenant == entry.tenant && e.digest == entry.digest);
                if !recorded {
                    let key = (
                        entry.erased_at,
                        entry.tenant.as_str().to_owned(),
                        entry.digest.as_str().to_owned(),
                    );
                    state.ledger.insert(key, entry);
                }
            }
            for subject in &tx.forget {
                state.tickets.retain(|_, t| !t.is(subject));
                state.forget_rectifications(subject);
                for row in state.jobs.values_mut().filter(|j| j.is(subject)) {
                    row.subject = None;
                    row.identifiers = SubjectIdentifiers::new();
                }
            }
            state.clear_lease(task, TaskStatus::Done);
            let row = state.job_mut(job)?;
            row.tasks_done += 1;
            row.in_flight = row.in_flight.saturating_sub(1);
            state.succeed(job, now)?;
        }
        for hook in tx.hooks {
            hook();
        }
        Ok(())
    }

    async fn job(&self, job: JobId) -> Result<Option<JobRecord>, StoreError> {
        Ok(self.lock()?.jobs.get(&job).map(|j| j.record(job)))
    }

    async fn parts(&self, job: JobId) -> Result<Vec<JobPart>, StoreError> {
        let state = self.lock()?;
        let mut parts = state
            .parts
            .iter()
            .filter_map(|(task, record)| {
                let task = state.tasks.get(task).filter(|t| t.job == job)?;
                Some((task, record))
            })
            .map(|(task, record)| {
                Ok(JobPart {
                    section: task
                        .section
                        .clone()
                        .ok_or_else(|| corrupt("a part's task names no section"))?,
                    seq: task.seq,
                    record: record.clone(),
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        parts.sort_by(|a, b| (&a.section, a.seq).cmp(&(&b.section, b.seq)));
        Ok(parts)
    }

    async fn blob_sweeps_due(
        &self,
        delay: Duration,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<BlobSweep>, StoreError> {
        let state = self.lock()?;
        let mut due: Vec<(OffsetDateTime, BlobSweep)> = state
            .jobs
            .iter()
            .filter_map(|(id, j)| {
                let finished = j.finished_at?;
                let wait = delay.saturating_mul(j.blob_sweeps + 1);
                let ready = expires(finished, wait).is_ok_and(|at| at <= now);
                let retry = j.blob_sweep_retry_at.is_none_or(|at| at <= now);
                (j.blob_sweeps < BLOB_SWEEPS && ready && retry).then_some((
                    finished,
                    BlobSweep {
                        job: *id,
                        done: j.blob_sweeps,
                    },
                ))
            })
            .collect();
        due.sort_by_key(|(finished, sweep)| (*finished, sweep.job));
        Ok(due
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|(_, sweep)| sweep)
            .collect())
    }

    async fn begin_blob_sweep(
        &self,
        sweep: BlobSweep,
        hold: Duration,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        let until = expires(now, hold)?;
        let mut state = self.lock()?;
        let Some(job) = state.jobs.get_mut(&sweep.job) else {
            return Ok(false);
        };
        let free = job.blob_sweep_until.is_none_or(|at| at <= now);
        if job.blob_sweeps != sweep.done || job.finished_at.is_none() || !free {
            return Ok(false);
        }
        job.blob_sweep_until = Some(until);
        Ok(true)
    }

    async fn record_blob_sweep(
        &self,
        sweep: BlobSweep,
        _now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        if let Some(job) = state.jobs.get_mut(&sweep.job)
            && job.blob_sweeps == sweep.done
            && job.finished_at.is_some()
        {
            job.blob_sweeps += 1;
            job.blob_sweep_retry_at = None;
            job.blob_sweep_until = None;
        }
        Ok(())
    }

    async fn defer_blob_sweep(
        &self,
        sweep: BlobSweep,
        delay: Duration,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        let retry_at = expires(now, delay)?;
        let mut state = self.lock()?;
        if let Some(job) = state.jobs.get_mut(&sweep.job)
            && job.blob_sweeps == sweep.done
        {
            job.blob_sweep_retry_at = Some(retry_at);
            job.blob_sweep_until = None;
        }
        Ok(())
    }

    async fn wait_for_work(&self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.work.notified()).await;
    }

    async fn record_erasure(
        &self,
        tx: &mut dyn StoreTx,
        entry: &LedgerEntry,
    ) -> Result<(), StoreError> {
        self.own_tx(tx)?.erasures.push(entry.clone());
        Ok(())
    }

    async fn erasures(
        &self,
        after: Option<&LedgerEntry>,
        limit: u32,
    ) -> Result<Vec<LedgerEntry>, StoreError> {
        let state = self.lock()?;
        let page = state
            .ledger
            .iter()
            .filter(|(key, _)| {
                after.is_none_or(|a| {
                    **key
                        > (
                            a.erased_at,
                            a.tenant.as_str().to_owned(),
                            a.digest.as_str().to_owned(),
                        )
                })
            })
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|(_, entry)| entry.clone())
            .collect();
        Ok(page)
    }

    async fn sweep_erasures(&self, cutoff: OffsetDateTime) -> Result<u64, StoreError> {
        let mut state = self.lock()?;
        let before = state.ledger.len();
        state.ledger.retain(|(at, _, _), _| *at >= cutoff);
        Ok(u64::try_from(before - state.ledger.len()).unwrap_or(u64::MAX))
    }

    async fn extend_deadline(
        &self,
        job: JobId,
        until: OffsetDateTime,
        reason: &ExtensionReason,
        now: OffsetDateTime,
    ) -> Result<ExtendOutcome, StoreError> {
        let mut state = self.lock_at(now)?;
        let Some(row) = state.jobs.get_mut(&job) else {
            return Ok(ExtendOutcome::NotFound);
        };
        if !row.active() {
            return Ok(ExtendOutcome::Ended);
        }
        if let Err(refused) = check_extension(row.deadline, row.extension.is_some(), until, now) {
            return Ok(refused);
        }
        let Some(original_deadline) = row.deadline.replace(until) else {
            unreachable!("check_extension refuses a job without a deadline")
        };
        row.extension = Some(DeadlineExtension {
            original_deadline,
            extended_at: now,
            reason: reason.clone(),
        });
        for task in state.tasks.values_mut().filter(|t| t.job == job) {
            task.deadline = Some(until);
        }
        Ok(ExtendOutcome::Extended)
    }

    async fn due_jobs(
        &self,
        before: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<JobRecord>, StoreError> {
        let state = self.lock()?;
        let mut due: Vec<_> = state
            .jobs
            .iter()
            .filter(|(_, j)| j.active() && j.deadline.is_some_and(|d| d < before))
            .collect();
        due.sort_by_key(|(id, j)| (j.deadline, **id));
        Ok(due
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|(id, j)| j.record(*id))
            .collect())
    }

    async fn subject_jobs(
        &self,
        subject: &SubjectRef,
        limit: u32,
    ) -> Result<Vec<SubjectJob>, StoreError> {
        let state = self.lock()?;
        let mut jobs: Vec<_> = state.jobs.iter().filter(|(_, j)| j.is(subject)).collect();
        jobs.sort_by_key(|(id, j)| std::cmp::Reverse((j.created_at, **id)));
        Ok(jobs
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|(id, j)| SubjectJob {
                record: j.record(*id),
                created_at: j.created_at,
                finished_at: j.finished_at,
            })
            .collect())
    }
}
