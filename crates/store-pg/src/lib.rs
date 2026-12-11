//! Postgres job store for the data-subject-request engine, in its own `tabula` schema.
//! See `README.md` for how a host integrates the engine.
//!
//! Lock order: an operation that settles a task locks the job row first, then the task row, and
//! may wait for both. The claim is the one exception: it locks a queued task with `SKIP LOCKED`
//! and then waits for its job row. That is safe only because nothing that holds a job row waits
//! for a *queued* task: cancelling queued tasks and the reap both use `SKIP LOCKED`. Keep it that
//! way when adding an operation, or a claim and a cancel deadlock.
//!
//! An export's job ends when its artifacts are recorded; its `Deliver` task still runs after that.
//! Every check of "is this task's job over" therefore exempts a deliver task of a succeeded job,
//! unless the export was withdrawn (`delivery_withdrawn`), which ends the delivery too.
//!
//! Every write that needs ownership compares the claim's `lease_id`, never the worker id: one
//! worker process runs several slots, and a slot must not settle a task another slot reclaimed.
//!
//! Queries are checked at compile time against this crate's own offline cache in `.sqlx/`.

mod artifacts;
mod audit;
mod catalog;
mod export;
mod ledger;
mod legal_holds;
mod outbox;
mod rectifications;
mod restrictions;

use std::any::Any;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgListener, PgPool};
use sqlx::{Postgres, Transaction};
use tabula_core::{
    BLOB_SWEEPS, BlobSweep, ClaimedTask, Completion, CreateOutcome, ExtendOutcome, ExtensionReason,
    FailureKind, Heartbeat, JobId, JobKind, JobPart, JobRecord, JobStatus, JobStore, LeaseId,
    LedgerEntry, NewJob, NewTask, PartRecord, Partition, ReapReport, Region, Settle, StoreError,
    StoreId, StoreTx, SubjectIdentifiers, SubjectJob, SubjectRef, TaskClass, TaskId, TaskPhase,
    TenantId, WorkerId, WorkerProfile, WrappedKey, next_phase,
};
use time::OffsetDateTime;
use tokio::sync::Mutex;
use uuid::Uuid;

pub use artifacts::{ArtifactSummary, ResumeReport};
pub use export::{
    CHECKSUM_FILE, MigrationFormat, SqlMigration, UnknownMigrationFormat, export_migrations,
    migrations,
};
pub use outbox::EVENTS_CHANNEL;

/// Channel notified whenever tasks are enqueued.
pub const NOTIFY_CHANNEL: &str = "tabula_tasks";

/// Expired leases repaired per reap batch.
const REAP_BATCH: i64 = 64;

/// The [`StoreTx`] of [`PgJobStore`]: a Postgres transaction, reachable with [`transaction`].
pub struct PgStoreTx {
    tx: Transaction<'static, Postgres>,
    /// The database it runs on, so a store over another database refuses it.
    database: Arc<str>,
    role: TxRole,
    finalized: bool,
}

/// Which `begin` opened a transaction, so each `commit` takes only its own: a finalizer's writes
/// must not commit without its task, whichever entry point they reach.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TxRole {
    Finalize,
    Restriction,
    Hold,
    Notice,
}

impl StoreTx for PgStoreTx {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

/// The Postgres transaction inside a [`StoreTx`] this store opened, for a host writing its own
/// tables in it. `None` for any other store's transaction.
pub fn transaction(tx: &mut dyn StoreTx) -> Option<&mut Transaction<'static, Postgres>> {
    tx.as_any()
        .downcast_mut::<PgStoreTx>()
        .map(|store_tx| &mut store_tx.tx)
}

/// Where a pool connects, as a name two pools on the same database share.
fn database_of(pool: &PgPool) -> Arc<str> {
    let options = pool.connect_options();
    let location = options.get_socket().map_or_else(
        || format!("{}:{}", options.get_host(), options.get_port()),
        |socket| format!("{}:{}", socket.display(), options.get_port()),
    );
    // Postgres connects to the database named like the user when none is given.
    let database = options
        .get_database()
        .unwrap_or_else(|| options.get_username());
    format!("{location}/{database}").into()
}

impl PgJobStore {
    fn begin_tx(&self, tx: Transaction<'static, Postgres>, role: TxRole) -> PgStoreTx {
        PgStoreTx {
            tx,
            database: Arc::clone(&self.database),
            role,
            finalized: false,
        }
    }

    /// The store transaction inside `tx`, refused when another database's store opened it.
    fn own_tx<'a>(&self, tx: &'a mut dyn StoreTx) -> Result<&'a mut PgStoreTx, StoreError> {
        let store_tx = tx
            .as_any()
            .downcast_mut::<PgStoreTx>()
            .ok_or_else(|| corrupt("not a Postgres store transaction"))?;
        if store_tx.database != self.database {
            return Err(corrupt("a transaction opened on another database"));
        }
        Ok(store_tx)
    }

    /// Takes back a transaction for commit, refused when another database's store or the other
    /// `begin` opened it.
    fn own_boxed_tx(&self, tx: Box<dyn StoreTx>, role: TxRole) -> Result<PgStoreTx, StoreError> {
        let store_tx = tx
            .into_any()
            .downcast::<PgStoreTx>()
            .map_err(|_| corrupt("not a Postgres store transaction"))?;
        if store_tx.database != self.database {
            return Err(corrupt("a transaction opened on another database"));
        }
        if store_tx.role != role {
            return Err(corrupt(match role {
                TxRole::Finalize => "only a finalize transaction commits through JobStore::commit",
                TxRole::Restriction => {
                    "only a restriction transaction commits through RestrictionStore::commit"
                }
                TxRole::Hold => {
                    "only a hold transaction commits through LegalHoldStore::commit_holds"
                }
                TxRole::Notice => {
                    "only a notice transaction commits through RectificationStore::commit_notices"
                }
            }));
        }
        Ok(*store_tx)
    }

    /// Cancels `subject`'s failed exports, so none is resumed or retried.
    async fn withdraw_failed_exports(
        &self,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        sqlx::query!(
            "UPDATE tabula.jobs SET status = 'cancelled', updated_at = $2
             WHERE kind = 'export' AND tenant_id = $3 AND subject_ref = $1 AND status = 'failed'",
            subject.id(),
            now,
            subject.tenant().as_str(),
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }
}

/// Runs this crate's migrations.
///
/// The history lives in `tabula._sqlx_migrations`, not the host's `public._sqlx_migrations`, so the
/// two migrators never see each other's versions. A tool that embeds the same migrations with
/// `sqlx::migrate!` must use the same schema and table name.
///
/// Run it before any host migration that refers to schema `tabula` (a `GRANT`, say): this creates
/// the schema. A host that runs migrations with its own tool exports them with
/// [`export_migrations`] instead, and never calls this.
///
/// # Errors
/// Returns the migration error from sqlx.
pub async fn migrate(pool: &PgPool) -> Result<(), sqlx::migrate::MigrateError> {
    let mut migrator = migrator();
    migrator.create_schema("tabula");
    migrator.dangerous_set_table_name("tabula._sqlx_migrations");
    migrator.run(pool).await
}

/// The migrations embedded at compile time.
fn migrator() -> sqlx::migrate::Migrator {
    sqlx::migrate!("./migrations")
}

/// Tuning for [`PgJobStore`].
///
/// With the `serde` feature it reads from configuration, every field defaulting to
/// [`Default`]'s value and durations written as `15m`. Call [`validate`](Self::validate) after
/// loading. The pool and the database URL stay with the host.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(default, deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct PgStoreConfig {
    /// Most tasks of one job leased at once, so one job cannot take every worker.
    pub max_in_flight_per_job: NonZeroU32,
    /// Delay before the first retry; doubles per attempt.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub retry_base: Duration,
    /// Longest retry delay.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub retry_max: Duration,
    /// Longest wait a section's retry hint (`SectionError::retry_after`) can ask for, so a
    /// hostile `Retry-After` cannot park a task for years.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub retry_after_max: Duration,
    /// How long after its creation a job without a deadline may keep deferring tasks whose
    /// source is not ready; a job with a deadline defers until the deadline instead.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub max_defer: Duration,
}

impl Default for PgStoreConfig {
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

/// Error returned for [`PgStoreConfig`] values that cannot work.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidPgStoreConfig {
    /// A duration that must be positive is zero.
    #[error("{0} must be greater than zero")]
    Zero(&'static str),
    /// The first retry delay is longer than the longest.
    #[error("retry_base ({base:?}) must not exceed retry_max ({max:?})")]
    RetryRange {
        /// The configured `retry_base`.
        base: Duration,
        /// The configured `retry_max`.
        max: Duration,
    },
}

impl PgStoreConfig {
    /// Checks the values. Nothing calls it implicitly: a host that loads the settings calls it
    /// once after loading.
    ///
    /// # Errors
    /// [`InvalidPgStoreConfig::Zero`] for a zero `retry_base`, `retry_after_max` or `max_defer`;
    /// [`InvalidPgStoreConfig::RetryRange`] when `retry_base` exceeds `retry_max`.
    pub fn validate(&self) -> Result<(), InvalidPgStoreConfig> {
        for (name, value) in [
            ("retry_base", self.retry_base),
            ("retry_after_max", self.retry_after_max),
            ("max_defer", self.max_defer),
        ] {
            if value.is_zero() {
                return Err(InvalidPgStoreConfig::Zero(name));
            }
        }
        if self.retry_base > self.retry_max {
            return Err(InvalidPgStoreConfig::RetryRange {
                base: self.retry_base,
                max: self.retry_max,
            });
        }
        Ok(())
    }
}

/// [`JobStore`] over Postgres.
#[derive(Debug)]
pub struct PgJobStore {
    pool: PgPool,
    database: Arc<str>,
    config: PgStoreConfig,
    listener: Mutex<Option<PgListener>>,
    /// Listens for new audit events, for `wait_for_events`.
    events_listener: Mutex<Option<PgListener>>,
}

impl PgJobStore {
    /// Wraps a pool. Call [`migrate`] first.
    #[must_use]
    pub fn new(pool: PgPool, config: PgStoreConfig) -> Self {
        Self {
            database: database_of(&pool),
            pool,
            config,
            listener: Mutex::new(None),
            events_listener: Mutex::new(None),
        }
    }

    /// The pool this store runs on, for a host reading its own tables beside it.
    #[must_use]
    pub const fn pool(&self) -> &PgPool {
        &self.pool
    }

    fn backoff(&self, attempts: i32) -> Duration {
        let exp = u32::try_from(attempts.saturating_sub(1))
            .unwrap_or(0)
            .min(20);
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
    async fn defer(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        task: Uuid,
        locked: &Locked,
        message: &str,
        not_before: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        let retry_at = match self.hinted(not_before, now)? {
            Some(at) => at,
            None => expires(now, self.config.retry_base)?,
        };
        let created_at = sqlx::query_scalar!(
            "SELECT created_at FROM tabula.jobs WHERE id = $1",
            locked.job.id
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(backend)?;
        let limit = match locked.job.deadline {
            Some(deadline) => deadline,
            None => expires(created_at, self.config.max_defer)?,
        };
        if retry_at > limit {
            let message = format!("{message} (still not ready at the job's deferral limit)");
            return fail_final(tx, task, locked, tabula_core::error_text(&message), now).await;
        }
        requeue(tx, task, locked, Some(message), retry_at, now).await?;
        sqlx::query!(
            "UPDATE tabula.tasks
             SET attempts = GREATEST(attempts - 1, 0), deferrals = deferrals + 1
             WHERE id = $1",
            task,
        )
        .execute(&mut **tx)
        .await
        .map_err(backend)?;
        Ok(())
    }

    /// Repairs one expired lease, skipping it if another transaction holds its job or task.
    async fn reap_one(
        &self,
        task: Uuid,
        now: OffsetDateTime,
        report: &mut ReapReport,
    ) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let Some(locked) = lock_task(&mut tx, task, Wait::Skip).await? else {
            return abandon(tx, false).await;
        };
        let expired =
            locked.status == "leased" && locked.lease_expires_at.is_some_and(|at| at < now);
        if !expired {
            return abandon(tx, false).await;
        }
        if !locked.runnable() {
            cancel_leased(&mut tx, task, &locked, now).await?;
            report.cancelled += 1;
        } else if locked.attempts >= locked.max_attempts {
            fail_final(
                &mut tx,
                task,
                &locked,
                "lease expired on the last attempt",
                now,
            )
            .await?;
            report.failed += 1;
        } else {
            requeue(&mut tx, task, &locked, None, now, now).await?;
            notify(&mut tx, locked.job.id).await?;
            report.requeued += 1;
        }
        tx.commit().await.map_err(backend)?;
        Ok(true)
    }
}

/// Rolls back a transaction that has nothing to commit, and returns `value`. Dropping it instead
/// leaves the rollback to sqlx, which runs it only when the connection is next used: until then
/// the transaction's row locks stay, and a `SKIP LOCKED` claim passes those rows over.
async fn abandon<T>(tx: Transaction<'_, Postgres>, value: T) -> Result<T, StoreError> {
    tx.rollback().await.map_err(backend)?;
    Ok(value)
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "a `map_err` adapter, which receives the error by value"
)]
fn backend(err: sqlx::Error) -> StoreError {
    StoreError::Backend(err.to_string())
}

fn corrupt(what: impl std::fmt::Display) -> StoreError {
    StoreError::Corrupt(what.to_string())
}

/// `now + span` (a lease or a backoff), or an error when it is too long to represent.
fn expires(now: OffsetDateTime, span: Duration) -> Result<OffsetDateTime, StoreError> {
    time::Duration::try_from(span)
        .ok()
        .and_then(|d| now.checked_add(d))
        .ok_or_else(|| corrupt("lease or backoff is too long to represent"))
}

fn to_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn to_u64(value: i64) -> u64 {
    u64::try_from(value).unwrap_or(0)
}

/// Job columns copied onto each of its tasks.
#[derive(Debug)]
struct JobCtx {
    id: Uuid,
    priority: i32,
    deadline: Option<OffsetDateTime>,
    max_attempts: i32,
}

/// Job and task state read under both row locks.
#[derive(Debug)]
struct Locked {
    job: JobCtx,
    kind: String,
    job_status: String,
    /// The export's artifacts were purged on request; its delivery must not run any more.
    delivery_withdrawn: bool,
    singleton_class: String,
    phase: String,
    status: String,
    lease_id: Option<Uuid>,
    lease_expires_at: Option<OffsetDateTime>,
    attempts: i32,
    max_attempts: i32,
}

impl Locked {
    fn owned_by(&self, lease: LeaseId) -> bool {
        self.status == "leased" && self.lease_id == Some(lease.as_uuid())
    }

    /// Whether the task may still run. An export's delivery outlives its job, until the export
    /// is withdrawn.
    fn runnable(&self) -> bool {
        match self.job_status.as_str() {
            "queued" | "running" => true,
            "succeeded" => self.phase == TaskPhase::Deliver.as_str() && !self.delivery_withdrawn,
            _ => false,
        }
    }
}

/// Whether [`lock_task`] waits for busy rows or skips them.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Wait {
    Block,
    Skip,
}

/// Locks a task's job, then the task, in that order. `None` if either is gone, or busy under
/// [`Wait::Skip`].
async fn lock_task(
    tx: &mut Transaction<'_, Postgres>,
    task: Uuid,
    wait: Wait,
) -> Result<Option<Locked>, StoreError> {
    let job_id = sqlx::query_scalar!("SELECT job_id FROM tabula.tasks WHERE id = $1", task)
        .fetch_optional(&mut **tx)
        .await
        .map_err(backend)?;
    let Some(job_id) = job_id else {
        return Ok(None);
    };
    let job = if wait == Wait::Skip {
        sqlx::query!(
            "SELECT kind, status, singleton_class, max_attempts, priority, deadline,
                    delivery_withdrawn
             FROM tabula.jobs WHERE id = $1 FOR UPDATE SKIP LOCKED",
            job_id,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(backend)?
        .map(|r| {
            (
                r.kind,
                r.status,
                r.singleton_class,
                r.max_attempts,
                r.priority,
                r.deadline,
                r.delivery_withdrawn,
            )
        })
    } else {
        sqlx::query!(
            "SELECT kind, status, singleton_class, max_attempts, priority, deadline,
                    delivery_withdrawn
             FROM tabula.jobs WHERE id = $1 FOR UPDATE",
            job_id,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(backend)?
        .map(|r| {
            (
                r.kind,
                r.status,
                r.singleton_class,
                r.max_attempts,
                r.priority,
                r.deadline,
                r.delivery_withdrawn,
            )
        })
    };
    let Some((
        kind,
        job_status,
        singleton_class,
        job_max_attempts,
        priority,
        deadline,
        delivery_withdrawn,
    )) = job
    else {
        return Ok(None);
    };
    let Some((phase, status, lease_id, lease_expires_at, attempts, max_attempts)) =
        lock_task_row(tx, task, wait).await?
    else {
        return Ok(None);
    };
    Ok(Some(Locked {
        job: JobCtx {
            id: job_id,
            priority,
            deadline,
            max_attempts: job_max_attempts,
        },
        kind,
        job_status,
        delivery_withdrawn,
        singleton_class,
        phase,
        status,
        lease_id,
        lease_expires_at,
        attempts,
        max_attempts,
    }))
}

/// A task row's lease state.
type TaskLease = (
    String,
    String,
    Option<Uuid>,
    Option<OffsetDateTime>,
    i32,
    i32,
);

/// Locks one task row; the caller holds its job's lock already.
async fn lock_task_row(
    tx: &mut Transaction<'_, Postgres>,
    task: Uuid,
    wait: Wait,
) -> Result<Option<TaskLease>, StoreError> {
    let row = if wait == Wait::Skip {
        sqlx::query!(
            "SELECT phase, status, lease_id, lease_expires_at, attempts, max_attempts
             FROM tabula.tasks WHERE id = $1 FOR UPDATE SKIP LOCKED",
            task,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(backend)?
        .map(|r| {
            (
                r.phase,
                r.status,
                r.lease_id,
                r.lease_expires_at,
                r.attempts,
                r.max_attempts,
            )
        })
    } else {
        sqlx::query!(
            "SELECT phase, status, lease_id, lease_expires_at, attempts, max_attempts
             FROM tabula.tasks WHERE id = $1 FOR UPDATE",
            task,
        )
        .fetch_optional(&mut **tx)
        .await
        .map_err(backend)?
        .map(|r| {
            (
                r.phase,
                r.status,
                r.lease_id,
                r.lease_expires_at,
                r.attempts,
                r.max_attempts,
            )
        })
    };
    Ok(row)
}

async fn notify(tx: &mut Transaction<'_, Postgres>, job: Uuid) -> Result<(), StoreError> {
    // `pg_notify` returns `void`, which has no Rust type; the cast gives the macro one.
    sqlx::query_scalar!(
        r#"SELECT pg_notify($1, $2)::text AS "sent""#,
        NOTIFY_CHANNEL,
        job.to_string(),
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// A task row to insert.
struct TaskRow<'a> {
    id: Uuid,
    phase: TaskPhase,
    class: &'a str,
    section: Option<&'a str>,
    partition: Option<&'a Partition>,
    seq: u32,
    level: u32,
}

/// Inserts a queued task. A second task for the same singleton phase, or for the same fan-out
/// slot `(phase, section, seq)`, is skipped; any other conflict, such as a reused id, is an
/// error. Returns whether a row was inserted.
async fn insert_task(
    tx: &mut Transaction<'_, Postgres>,
    job: &JobCtx,
    task: TaskRow<'_>,
    now: OffsetDateTime,
) -> Result<bool, StoreError> {
    let cost = task.partition.map_or(0, |p| to_i64(p.cost));
    let seq = i32::try_from(task.seq).map_err(corrupt)?;
    let level = i32::try_from(task.level).map_err(corrupt)?;
    let partition = task
        .partition
        .map(serde_json::to_value)
        .transpose()
        .map_err(corrupt)?;
    let result = if task.phase.is_singleton() {
        sqlx::query!(
            "INSERT INTO tabula.tasks
                 (id, job_id, phase, class, section, partition, seq, cost, status, max_attempts,
                  priority, deadline, available_at, created_at, updated_at, tenant_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'queued', $9, $10, $11, $12, $12, $12,
                     (SELECT tenant_id FROM tabula.jobs WHERE id = $2))
             ON CONFLICT (job_id, phase)
                 WHERE phase IN ('plan', 'assemble', 'verify', 'deliver', 'finalize')
             DO NOTHING",
            task.id,
            job.id,
            task.phase.as_str(),
            task.class,
            task.section,
            partition,
            seq,
            cost,
            job.max_attempts,
            job.priority,
            job.deadline,
            now,
        )
        .execute(&mut **tx)
        .await
    } else {
        sqlx::query!(
            "INSERT INTO tabula.tasks
                 (id, job_id, phase, class, section, partition, seq, cost, status, max_attempts,
                  priority, deadline, available_at, created_at, updated_at, level, held, tenant_id)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, 'queued', $9, $10, $11, $12, $12, $12,
                     $13, $13 > 0, (SELECT tenant_id FROM tabula.jobs WHERE id = $2))
             ON CONFLICT (job_id, phase, section, seq)
                 WHERE phase IN ('section_plan', 'extract', 'erase', 'section_verify')
             DO NOTHING",
            task.id,
            job.id,
            task.phase.as_str(),
            task.class,
            task.section,
            partition,
            seq,
            cost,
            job.max_attempts,
            job.priority,
            job.deadline,
            now,
            level,
        )
        .execute(&mut **tx)
        .await
    }
    .map_err(backend)?;
    Ok(result.rows_affected() == 1)
}

/// Moves the job on once nothing of it is outstanding: enqueues the next singleton phase, skips
/// a fan-out phase that planned no tasks, or marks the job succeeded. An export succeeds when its
/// assembly finishes, in the same transaction that enqueues its delivery. Runs under the job
/// lock, so two final completions cannot both enqueue. Returns whether a task was enqueued.
async fn advance(
    tx: &mut Transaction<'_, Postgres>,
    locked: &Locked,
    finished: TaskPhase,
    now: OffsetDateTime,
) -> Result<bool, StoreError> {
    let outstanding = sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM tabula.tasks
           WHERE job_id = $1 AND status IN ('queued', 'leased') AND NOT held"#,
        locked.job.id,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(backend)?;
    if outstanding > 0 {
        return Ok(false);
    }
    // The level below is done: release the lowest held one. Held tasks count as outstanding, so
    // the phase cannot end before every level has run.
    let released = sqlx::query!(
        "UPDATE tabula.tasks SET held = false, available_at = $2, updated_at = $2
         WHERE job_id = $1 AND held AND status = 'queued' AND level = (
             SELECT min(level) FROM tabula.tasks
             WHERE job_id = $1 AND held AND status = 'queued'
         )",
        locked.job.id,
        now,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?
    .rows_affected();
    if released > 0 {
        return Ok(true);
    }
    let kind = JobKind::parse(&locked.kind).ok_or_else(|| corrupt(&locked.kind))?;
    if finished == TaskPhase::Assemble || next_phase(kind, finished).is_none() {
        succeed(tx, locked.job.id, finished == TaskPhase::Deliver, now).await?;
    }
    let mut phase = finished;
    loop {
        match next_phase(kind, phase) {
            None => return Ok(false),
            Some(next) if next.is_singleton() => {
                let row = TaskRow {
                    id: TaskId::new().as_uuid(),
                    phase: next,
                    class: &locked.singleton_class,
                    section: None,
                    partition: None,
                    seq: 0,
                    level: 0,
                };
                let inserted = insert_task(tx, &locked.job, row, now).await?;
                if inserted {
                    sqlx::query!(
                        "UPDATE tabula.jobs SET tasks_total = tasks_total + 1 WHERE id = $1",
                        locked.job.id,
                    )
                    .execute(&mut **tx)
                    .await
                    .map_err(backend)?;
                }
                return Ok(inserted);
            }
            Some(next) => phase = next,
        }
    }
}

/// Marks a job succeeded, once, and records its delivery when that is what finished.
async fn succeed(
    tx: &mut Transaction<'_, Postgres>,
    job: Uuid,
    delivered: bool,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE tabula.jobs
         SET status = 'succeeded', finished_at = COALESCE(finished_at, $2), updated_at = $2,
             delivered_at = CASE WHEN $3 THEN $2 ELSE delivered_at END
         WHERE id = $1",
        job,
        now,
        delivered,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// Fails a leased task for good, fails its job and cancels the job's queued tasks. A delivery
/// that fails leaves its job succeeded: the export exists and can be downloaded.
async fn fail_final(
    tx: &mut Transaction<'_, Postgres>,
    task: Uuid,
    locked: &Locked,
    message: &str,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE tabula.tasks
         SET status = 'failed', lease_owner = NULL, lease_id = NULL, lease_expires_at = NULL,
             last_error = $2, updated_at = $3
         WHERE id = $1",
        task,
        message,
        now,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    sqlx::query!(
        "UPDATE tabula.jobs
         SET in_flight = in_flight - 1,
             error = CASE WHEN status IN ('queued', 'running') THEN $2 ELSE error END,
             finished_at = CASE WHEN status IN ('queued', 'running') THEN $3 ELSE finished_at END,
             status = CASE WHEN status IN ('queued', 'running') THEN 'failed' ELSE status END,
             updated_at = $3
         WHERE id = $1",
        locked.job.id,
        message,
        now,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    cancel_queued(tx, locked.job.id, now).await
}

/// Cancels a job's queued tasks.
///
/// `SKIP LOCKED` is load-bearing: a claim may hold a queued task's lock while it waits for the
/// job row this caller holds. A skipped task stays queued on an ended job; the claim cannot take
/// it, and [`JobStore::reap`] cancels it.
async fn cancel_queued(
    tx: &mut Transaction<'_, Postgres>,
    job: Uuid,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE tabula.tasks SET status = 'cancelled', updated_at = $2
         WHERE id IN (
             SELECT id FROM tabula.tasks WHERE job_id = $1 AND status = 'queued'
             FOR UPDATE SKIP LOCKED
         )",
        job,
        now,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// Returns a leased slot of the job.
async fn release_slot(tx: &mut Transaction<'_, Postgres>, job: Uuid) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE tabula.jobs SET in_flight = in_flight - 1 WHERE id = $1",
        job
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// Cancels a leased task of an ended job and frees its slot.
async fn cancel_leased(
    tx: &mut Transaction<'_, Postgres>,
    task: Uuid,
    locked: &Locked,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE tabula.tasks
         SET status = 'cancelled', lease_owner = NULL, lease_id = NULL, lease_expires_at = NULL,
             updated_at = $2
         WHERE id = $1",
        task,
        now,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    release_slot(tx, locked.job.id).await
}

/// Returns a leased task to the queue and frees its slot.
async fn requeue(
    tx: &mut Transaction<'_, Postgres>,
    task: Uuid,
    locked: &Locked,
    error: Option<&str>,
    available_at: OffsetDateTime,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE tabula.tasks
         SET status = 'queued', lease_owner = NULL, lease_id = NULL, lease_expires_at = NULL,
             last_error = COALESCE($2, last_error), available_at = $3, updated_at = $4
         WHERE id = $1",
        task,
        error,
        available_at,
        now,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    release_slot(tx, locked.job.id).await
}

struct ClaimRow {
    id: Uuid,
    lease_id: Uuid,
    job_id: Uuid,
    kind: String,
    phase: String,
    class: String,
    section: Option<String>,
    partition: Option<serde_json::Value>,
    seq: i32,
    attempts: i32,
    tenant_id: String,
    subject_ref: Option<String>,
    subject_identifiers: serde_json::Value,
    region: Option<String>,
    as_of: OffsetDateTime,
    options: serde_json::Value,
    part_key_id: Option<String>,
    part_key: Option<Vec<u8>>,
}

impl ClaimRow {
    fn into_claimed(self) -> Result<ClaimedTask, StoreError> {
        Ok(ClaimedTask {
            id: TaskId::from_uuid(self.id),
            lease: LeaseId::from_uuid(self.lease_id),
            job_id: JobId::from_uuid(self.job_id),
            kind: JobKind::parse(&self.kind).ok_or_else(|| corrupt(&self.kind))?,
            phase: TaskPhase::parse(&self.phase).ok_or_else(|| corrupt(&self.phase))?,
            class: TaskClass::new(self.class).map_err(corrupt)?,
            section: self.section,
            partition: self
                .partition
                .map(serde_json::from_value)
                .transpose()
                .map_err(corrupt)?,
            seq: u32::try_from(self.seq).map_err(corrupt)?,
            attempts: u32::try_from(self.attempts).map_err(corrupt)?,
            subject: subject_of(self.tenant_id, self.subject_ref)?,
            identifiers: serde_json::from_value(self.subject_identifiers).map_err(corrupt)?,
            region: self.region.map(Region::new).transpose().map_err(corrupt)?,
            as_of: self.as_of,
            options: self.options,
            part_key: match (self.part_key_id, self.part_key) {
                (Some(key_id), Some(bytes)) => Some(WrappedKey { key_id, bytes }),
                (None, None) => None,
                _ => return Err(corrupt("a job's part key is half recorded")),
            },
        })
    }
}

/// Inserts a job and enqueues its `Plan` task inside `tx`.
async fn insert_job(
    tx: &mut Transaction<'_, Postgres>,
    job: NewJob,
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    let max_attempts = i32::try_from(job.max_attempts.max(1)).unwrap_or(i32::MAX);
    let identifiers = serde_json::to_value(&job.identifiers).map_err(corrupt)?;
    sqlx::query!(
        "INSERT INTO tabula.jobs
             (id, kind, subject_ref, external_ref, status, priority, deadline, as_of, options,
              tasks_total, singleton_class, max_attempts, created_at, updated_at, tenant_id,
              subject_identifiers, region)
         VALUES ($1, $2, $3, $4, 'queued', $5, $6, $7, $8, 1, $9, $10, $11, $11, $12, $13, $14)",
        job.id.as_uuid(),
        job.kind.as_str(),
        job.subject.as_ref().map(SubjectRef::id),
        job.external_ref,
        job.priority,
        job.deadline,
        job.as_of,
        job.options,
        job.singleton_class.as_str(),
        max_attempts,
        now,
        job.subject
            .as_ref()
            .map_or(TenantId::DEFAULT, |s| s.tenant().as_str()),
        identifiers,
        job.region.as_ref().map(Region::as_str),
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    let ctx = JobCtx {
        id: job.id.as_uuid(),
        priority: job.priority,
        deadline: job.deadline,
        max_attempts,
    };
    let plan = TaskRow {
        id: TaskId::new().as_uuid(),
        phase: TaskPhase::Plan,
        class: job.singleton_class.as_str(),
        section: None,
        partition: None,
        seq: 0,
        level: 0,
    };
    insert_task(tx, &ctx, plan, now).await?;
    notify(tx, ctx.id).await
}

/// A job as a host reports it: the [`JobRecord`] plus who and when.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct JobSummary {
    /// Status and progress.
    pub record: JobRecord,
    /// The data subject, if any.
    pub subject: Option<SubjectRef>,
    /// The host's request id.
    pub external_ref: String,
    /// When the job was requested. Not a snapshot time.
    pub as_of: OffsetDateTime,
    /// When the job was created.
    pub created_at: OffsetDateTime,
    /// When the job ended, if it has.
    pub finished_at: Option<OffsetDateTime>,
    /// When the subject was told, for an export.
    pub delivered_at: Option<OffsetDateTime>,
}

/// Serialises, until `tx` ends, everything that makes a job of `kind` active for `subject`.
async fn lock_active(
    tx: &mut Transaction<'_, Postgres>,
    kind: JobKind,
    tenant: &str,
    subject: &str,
) -> Result<(), StoreError> {
    // The tenant charset has no ':', so two (tenant, subject) pairs cannot share a key.
    let lock_key = format!("tabula.active:{}:{tenant}:{subject}", kind.as_str());
    sqlx::query_scalar!(
        "SELECT pg_advisory_xact_lock(hashtextextended($1, 0))::text AS \"locked\"",
        lock_key,
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// One task of a job, as an operator sees its progress.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct TaskProgress {
    /// Its phase.
    pub phase: TaskPhase,
    /// The section, for section-scoped phases.
    pub section: Option<String>,
    /// Its erase level.
    pub level: u32,
    /// Its status.
    pub status: tabula_core::TaskStatus,
    /// Whether it waits for a lower erase level.
    pub held: bool,
    /// Attempts made so far.
    pub attempts: u32,
    /// The last failure, if any.
    pub last_error: Option<String>,
}

/// [`JobStore::create_job_unless_active`] inside the host's transaction `tx`, so the job and
/// the host's own writes (an erasure's freeze) commit together.
///
/// # Errors
/// As [`JobStore::create_job_unless_active`].
pub async fn create_job_unless_active_in(
    tx: &mut Transaction<'_, Postgres>,
    job: NewJob,
    now: OffsetDateTime,
) -> Result<CreateOutcome, StoreError> {
    let subject = job
        .subject
        .clone()
        .ok_or_else(|| corrupt("a job without a subject cannot be checked for an active one"))?;
    lock_active(tx, job.kind, subject.tenant().as_str(), subject.id()).await?;
    let active = sqlx::query_scalar!(
        "SELECT id FROM tabula.jobs
         WHERE tenant_id = $3 AND subject_ref = $1 AND kind = $2
           AND status IN ('queued', 'running')
         LIMIT 1",
        subject.id(),
        job.kind.as_str(),
        subject.tenant().as_str(),
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(backend)?;
    if let Some(id) = active {
        return Ok(CreateOutcome::Active(JobId::from_uuid(id)));
    }
    insert_job(tx, job, now).await?;
    Ok(CreateOutcome::Created)
}

/// The newest queued or running job of `kind` for `subject`, read inside the host's transaction.
///
/// # Errors
/// [`StoreError::Backend`].
pub async fn active_job_in(
    tx: &mut Transaction<'_, Postgres>,
    kind: JobKind,
    subject: &SubjectRef,
) -> Result<Option<JobId>, StoreError> {
    let id = sqlx::query_scalar!(
        "SELECT id FROM tabula.jobs
         WHERE tenant_id = $3 AND subject_ref = $1 AND kind = $2
           AND status IN ('queued', 'running')
         ORDER BY created_at DESC, id DESC LIMIT 1",
        subject.id(),
        kind.as_str(),
        subject.tenant().as_str(),
    )
    .fetch_optional(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(id.map(JobId::from_uuid))
}

/// A failed job, as a host auditing failures lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct FailedJob {
    /// The job.
    pub id: JobId,
    /// Its error.
    pub error: Option<String>,
    /// When it failed.
    pub finished_at: OffsetDateTime,
}

struct SummaryRow {
    id: Uuid,
    kind: String,
    status: String,
    error: Option<String>,
    tasks_total: i64,
    tasks_done: i64,
    tenant_id: String,
    subject_ref: Option<String>,
    external_ref: String,
    as_of: OffsetDateTime,
    created_at: OffsetDateTime,
    finished_at: Option<OffsetDateTime>,
    delivered_at: Option<OffsetDateTime>,
    deadline: Option<OffsetDateTime>,
    original_deadline: Option<OffsetDateTime>,
    deadline_extended_at: Option<OffsetDateTime>,
    extension_reason: Option<String>,
}

/// The subject a row names, from its `tenant_id` and `subject_ref` columns.
pub(crate) fn subject_of(
    tenant: String,
    subject: Option<String>,
) -> Result<Option<SubjectRef>, StoreError> {
    subject
        .map(|id| {
            SubjectRef::in_tenant(TenantId::new(tenant).map_err(corrupt)?, id).map_err(corrupt)
        })
        .transpose()
}

impl SummaryRow {
    fn into_summary(self) -> Result<JobSummary, StoreError> {
        let record = ledger::JobRow {
            id: self.id,
            kind: self.kind,
            tenant_id: self.tenant_id.clone(),
            subject_ref: self.subject_ref.clone(),
            status: self.status,
            error: self.error,
            tasks_total: self.tasks_total,
            tasks_done: self.tasks_done,
            deadline: self.deadline,
            original_deadline: self.original_deadline,
            deadline_extended_at: self.deadline_extended_at,
            extension_reason: self.extension_reason,
        }
        .into_record()?;
        Ok(JobSummary {
            record,
            subject: subject_of(self.tenant_id, self.subject_ref)?,
            external_ref: self.external_ref,
            as_of: self.as_of,
            created_at: self.created_at,
            finished_at: self.finished_at,
            delivered_at: self.delivered_at,
        })
    }
}

impl PgJobStore {
    /// Re-runs a failed job: its failed and cancelled tasks are queued again with fresh attempts,
    /// keeping their erase levels. An export whose blob sweep has begun is planned again
    /// instead, since its parts may be gone. `false` when the job is not failed.
    ///
    /// # Errors
    /// [`StoreError::Busy`] while a blob sweep of the job may still be deleting: the new parts
    /// would go under the prefix it deletes. [`StoreError::Backend`].
    pub async fn retry_job(&self, job: JobId, now: OffsetDateTime) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let failed = sqlx::query!(
            "SELECT kind, singleton_class, blob_sweep_begun, blob_sweep_until FROM tabula.jobs
             WHERE id = $1 AND status = 'failed' FOR UPDATE",
            job.as_uuid(),
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(failed) = failed else {
            return abandon(tx, false).await;
        };
        let export = failed.kind == JobKind::Export.as_str();
        if export && failed.blob_sweep_until.is_some_and(|until| until > now) {
            tx.rollback().await.map_err(backend)?;
            return Err(StoreError::Busy(job));
        }
        if export && failed.blob_sweep_begun {
            // Its parts may be gone, so the export starts over from planning.
            self.replan(&mut tx, job, &failed.singleton_class, now)
                .await?;
            tx.commit().await.map_err(backend)?;
            return Ok(true);
        }
        // A held task stays held; the lowest level still owing work is released below, as a
        // completion would.
        sqlx::query!(
            "UPDATE tabula.tasks
             SET status = 'queued', attempts = 0, available_at = $2, updated_at = $2
             WHERE job_id = $1 AND status IN ('failed', 'cancelled')",
            job.as_uuid(),
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query!(
            "UPDATE tabula.tasks SET held = true
             WHERE job_id = $1 AND status = 'queued' AND phase = 'erase' AND level > (
                 SELECT min(level) FROM tabula.tasks
                 WHERE job_id = $1 AND status = 'queued' AND phase = 'erase'
             )",
            job.as_uuid(),
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query!(
            "UPDATE tabula.tasks SET held = false
             WHERE job_id = $1 AND status = 'queued' AND phase = 'erase' AND level = (
                 SELECT min(level) FROM tabula.tasks
                 WHERE job_id = $1 AND status = 'queued' AND phase = 'erase'
             )",
            job.as_uuid(),
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query!(
            "UPDATE tabula.jobs
             SET status = 'queued', error = NULL, finished_at = NULL, blob_sweeps = 0,
                 blob_sweep_retry_at = NULL, updated_at = $2
             WHERE id = $1",
            job.as_uuid(),
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        notify(&mut tx, job.as_uuid()).await?;
        tx.commit().await.map_err(backend)?;
        Ok(true)
    }

    /// Drops a locked failed job's tasks and parts and queues a fresh plan task, as creating it
    /// did. Leftover blobs under its prefix are swept once it ends again.
    async fn replan(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        job: JobId,
        class: &str,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        sqlx::query!("DELETE FROM tabula.parts WHERE job_id = $1", job.as_uuid())
            .execute(&mut **tx)
            .await
            .map_err(backend)?;
        sqlx::query!("DELETE FROM tabula.tasks WHERE job_id = $1", job.as_uuid())
            .execute(&mut **tx)
            .await
            .map_err(backend)?;
        let ctx = sqlx::query!(
            "UPDATE tabula.jobs
             SET status = 'queued', error = NULL, finished_at = NULL, blob_sweeps = 0,
                 blob_sweep_retry_at = NULL, blob_sweep_begun = false, tasks_total = 1,
                 tasks_done = 0, in_flight = 0, updated_at = $2
             WHERE id = $1
             RETURNING priority, deadline, max_attempts",
            job.as_uuid(),
            now,
        )
        .fetch_one(&mut **tx)
        .await
        .map_err(backend)?;
        let ctx = JobCtx {
            id: job.as_uuid(),
            priority: ctx.priority,
            deadline: ctx.deadline,
            max_attempts: ctx.max_attempts,
        };
        let plan = TaskRow {
            id: TaskId::new().as_uuid(),
            phase: TaskPhase::Plan,
            class,
            section: None,
            partition: None,
            seq: 0,
            level: 0,
        };
        insert_task(tx, &ctx, plan, now).await?;
        notify(tx, ctx.id).await
    }

    /// The job's tasks, by phase then section, for an operator following its progress.
    ///
    /// # Errors
    /// [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn task_progress(&self, job: JobId) -> Result<Vec<TaskProgress>, StoreError> {
        let rows = sqlx::query!(
            "SELECT phase, section, level, status, attempts, last_error, held
             FROM tabula.tasks WHERE job_id = $1
             ORDER BY created_at, level, section NULLS FIRST, seq",
            job.as_uuid(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|r| {
                Ok(TaskProgress {
                    phase: TaskPhase::parse(&r.phase).ok_or_else(|| corrupt(&r.phase))?,
                    section: r.section,
                    level: u32::try_from(r.level).map_err(corrupt)?,
                    status: tabula_core::TaskStatus::parse(&r.status)
                        .ok_or_else(|| corrupt(&r.status))?,
                    held: r.held,
                    attempts: u32::try_from(r.attempts).map_err(corrupt)?,
                    last_error: r.last_error,
                })
            })
            .collect()
    }

    /// Failed jobs of `kind` that failed at or after `since`, oldest first, at most `limit`.
    ///
    /// # Errors
    /// [`StoreError::Backend`].
    pub async fn failed_jobs(
        &self,
        kind: JobKind,
        since: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<FailedJob>, StoreError> {
        let rows = sqlx::query!(
            r#"SELECT id, error, finished_at AS "finished_at!" FROM tabula.jobs
               WHERE kind = $1 AND status = 'failed' AND finished_at >= $2
               ORDER BY finished_at, id
               LIMIT $3"#,
            kind.as_str(),
            since,
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|r| FailedJob {
                id: JobId::from_uuid(r.id),
                error: r.error,
                finished_at: r.finished_at,
            })
            .collect())
    }

    /// Jobs of `kind`, newest first, at most `limit`, optionally only those in `status`.
    ///
    /// # Errors
    /// [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn jobs_of_kind(
        &self,
        kind: JobKind,
        status: Option<JobStatus>,
        limit: u32,
    ) -> Result<Vec<JobSummary>, StoreError> {
        sqlx::query_as!(
            SummaryRow,
            "SELECT id, kind, status, error, tasks_total, tasks_done, tenant_id, subject_ref, external_ref,
                    as_of, created_at, finished_at, delivered_at, deadline, original_deadline,
                    deadline_extended_at, extension_reason
             FROM tabula.jobs
             WHERE kind = $1 AND ($2::text IS NULL OR status = $2)
             ORDER BY created_at DESC, id DESC
             LIMIT $3",
            kind.as_str(),
            status.map(JobStatus::as_str),
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(SummaryRow::into_summary)
        .collect()
    }

    /// The subject's jobs of `kind`, newest first, at most `limit`.
    ///
    /// # Errors
    /// [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn jobs_for_subject(
        &self,
        kind: JobKind,
        subject: &SubjectRef,
        limit: u32,
    ) -> Result<Vec<JobSummary>, StoreError> {
        sqlx::query_as!(
            SummaryRow,
            "SELECT id, kind, status, error, tasks_total, tasks_done, tenant_id, subject_ref, external_ref,
                    as_of, created_at, finished_at, delivered_at, deadline, original_deadline,
                    deadline_extended_at, extension_reason
             FROM tabula.jobs
             WHERE tenant_id = $4 AND subject_ref = $1 AND kind = $2
             ORDER BY created_at DESC, id DESC
             LIMIT $3",
            subject.id(),
            kind.as_str(),
            i64::from(limit),
            subject.tenant().as_str(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(SummaryRow::into_summary)
        .collect()
    }

    /// One job with its subject and timestamps, or `None` when it does not exist.
    ///
    /// # Errors
    /// [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn job_summary(&self, job: JobId) -> Result<Option<JobSummary>, StoreError> {
        sqlx::query_as!(
            SummaryRow,
            "SELECT id, kind, status, error, tasks_total, tasks_done, tenant_id, subject_ref, external_ref,
                    as_of, created_at, finished_at, delivered_at, deadline, original_deadline,
                    deadline_extended_at, extension_reason
             FROM tabula.jobs WHERE id = $1",
            job.as_uuid(),
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .map(SummaryRow::into_summary)
        .transpose()
    }

    /// The newest job of `kind` started for each of `tenant`'s requests, by its request id.
    /// Request ids are the host's and need only be unique within a tenant.
    ///
    /// # Errors
    /// [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn latest_jobs_for_refs(
        &self,
        tenant: &TenantId,
        kind: JobKind,
        external_refs: &[String],
    ) -> Result<Vec<JobSummary>, StoreError> {
        sqlx::query_as!(
            SummaryRow,
            "SELECT DISTINCT ON (external_ref)
                    id, kind, status, error, tasks_total, tasks_done, tenant_id, subject_ref, external_ref,
                    as_of, created_at, finished_at, delivered_at, deadline, original_deadline,
                    deadline_extended_at, extension_reason
             FROM tabula.jobs WHERE tenant_id = $3 AND external_ref = ANY($1) AND kind = $2
             ORDER BY external_ref, created_at DESC, id DESC",
            external_refs,
            kind.as_str(),
            tenant.as_str(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(SummaryRow::into_summary)
        .collect()
    }
}

/// Refuses a completion its task's phase cannot record.
fn check_completion(kind: JobKind, phase: TaskPhase, done: &Completion) -> Result<(), StoreError> {
    // A finalize commits the host's writes with its task, so it settles only through
    // `complete_finalize`; settling it here would succeed the job without them.
    if phase == TaskPhase::Finalize {
        return Err(corrupt(
            "a finalize task completes through complete_finalize",
        ));
    }
    // Singletons are enqueued by `advance`; a caller may only fan out into the next phase.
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
    // A fan-out task is unique per section and seq; without a section the index cannot
    // tell two apart, and its part would not parse back.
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

/// Records the export's part key. The first plan to complete fixes it: a re-plan after a retry
/// keeps it, so parts already written under it still open.
async fn record_part_key(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    job: Uuid,
    key: &WrappedKey,
) -> Result<(), StoreError> {
    sqlx::query!(
        "UPDATE tabula.jobs SET part_key_id = $2, part_key = $3
         WHERE id = $1 AND part_key IS NULL",
        job,
        key.key_id,
        key.bytes,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

/// Records what a resolver added to the job's identifiers. A subject forgotten since keeps none:
/// the update only touches a job that still names its subject.
async fn record_identifiers(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    job: Uuid,
    identifiers: &SubjectIdentifiers,
) -> Result<(), StoreError> {
    let value = serde_json::to_value(identifiers).map_err(|e| corrupt(e.to_string()))?;
    sqlx::query!(
        "UPDATE tabula.jobs SET subject_identifiers = $2
         WHERE id = $1 AND subject_ref IS NOT NULL",
        job,
        value,
    )
    .execute(&mut **tx)
    .await
    .map_err(backend)?;
    Ok(())
}

#[async_trait]
impl JobStore for PgJobStore {
    async fn create_job(&self, job: NewJob, now: OffsetDateTime) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        insert_job(&mut tx, job, now).await?;
        tx.commit().await.map_err(backend)
    }

    async fn create_job_unless_active(
        &self,
        job: NewJob,
        now: OffsetDateTime,
    ) -> Result<CreateOutcome, StoreError> {
        // A transaction-scoped advisory lock on `(kind, subject)` serialises concurrent creators.
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let outcome = create_job_unless_active_in(&mut tx, job, now).await?;
        if outcome == CreateOutcome::Created {
            tx.commit().await.map_err(backend)?;
        }
        Ok(outcome)
    }

    async fn active_job(
        &self,
        kind: JobKind,
        subject: &SubjectRef,
    ) -> Result<Option<JobId>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let active = active_job_in(&mut tx, kind, subject).await?;
        tx.commit().await.map_err(backend)?;
        Ok(active)
    }

    async fn claim(
        &self,
        worker: &WorkerId,
        profile: &WorkerProfile,
        now: OffsetDateTime,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        let classes: Vec<String> = profile
            .classes
            .iter()
            .map(|c| c.as_str().to_owned())
            .collect();
        let cap = i32::try_from(self.config.max_in_flight_per_job.get()).unwrap_or(i32::MAX);
        // `pick` locks only the task, so concurrent claims spread over one job's tasks. `bump`
        // then waits for the job row and re-checks the cap against the committed `in_flight`
        // (Postgres re-evaluates the predicate after the wait), so two claims cannot both pass a
        // stale count. If the cap filled meanwhile, nothing is leased and the claim returns None.
        let row = sqlx::query_as!(
            ClaimRow,
            r#"
WITH pick AS (
    SELECT c.id, c.job_id, c.phase
    FROM tabula.tasks c
    WHERE c.status = 'queued' AND NOT c.held
      AND c.available_at <= $3
      AND c.class = ANY($4)
      AND c.cost <= $5
      AND EXISTS (
          SELECT 1 FROM tabula.jobs j
          WHERE j.id = c.job_id AND j.in_flight < $6
            AND (j.status IN ('queued', 'running')
                 OR (j.status = 'succeeded' AND c.phase = 'deliver' AND NOT j.delivery_withdrawn))
      )
    ORDER BY c.priority, c.deadline NULLS LAST, c.id
    LIMIT 1
    FOR UPDATE OF c SKIP LOCKED
),
bump AS (
    UPDATE tabula.jobs j
    SET in_flight = j.in_flight + 1,
        status = CASE WHEN j.status = 'queued' THEN 'running' ELSE j.status END,
        updated_at = $3
    FROM pick
    WHERE j.id = pick.job_id AND j.in_flight < $6
      AND (j.status IN ('queued', 'running')
           OR (j.status = 'succeeded' AND pick.phase = 'deliver' AND NOT j.delivery_withdrawn))
    RETURNING j.id, j.kind, j.tenant_id, j.subject_ref, j.subject_identifiers, j.region, j.as_of,
              j.options, j.part_key_id, j.part_key
)
UPDATE tabula.tasks t
SET status = 'leased', lease_owner = $1, lease_id = $7, lease_expires_at = $2,
    attempts = t.attempts + 1, updated_at = $3
FROM pick, bump
WHERE t.id = pick.id AND bump.id = pick.job_id
RETURNING t.id AS "id!", t.lease_id AS "lease_id!", t.job_id AS "job_id!", bump.kind AS "kind!",
          t.phase AS "phase!", t.class AS "class!", t.section, t.partition, t.seq AS "seq!",
          t.attempts AS "attempts!", bump.tenant_id AS "tenant_id!", bump.subject_ref,
          bump.subject_identifiers AS "subject_identifiers!", bump.region, bump.as_of AS "as_of!",
          bump.options AS "options!", bump.part_key_id, bump.part_key
"#,
            worker.as_str(),
            expires(now, profile.lease)?,
            now,
            &classes,
            to_i64(profile.max_task_cost),
            cap,
            LeaseId::new().as_uuid(),
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(ClaimRow::into_claimed).transpose()
    }

    async fn heartbeat(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        lease: Duration,
        now: OffsetDateTime,
    ) -> Result<Heartbeat, StoreError> {
        let result = sqlx::query!(
            "UPDATE tabula.tasks t SET lease_expires_at = $3, updated_at = $4
             FROM tabula.jobs j
             WHERE t.id = $1 AND t.lease_id = $2 AND t.status = 'leased'
               AND j.id = t.job_id
               AND (j.status IN ('queued', 'running')
                    OR (j.status = 'succeeded' AND t.phase = 'deliver' AND NOT j.delivery_withdrawn))",
            task.as_uuid(),
            lease_id.as_uuid(),
            expires(now, lease)?,
            now,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        if result.rows_affected() == 1 {
            return Ok(Heartbeat::Extended);
        }
        // Lost the lease, or the job ended: decide under the locks.
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let outcome = match lock_task(&mut tx, task.as_uuid(), Wait::Block).await? {
            Some(locked) if locked.owned_by(lease_id) && !locked.runnable() => {
                cancel_leased(&mut tx, task.as_uuid(), &locked, now).await?;
                Heartbeat::Cancelled
            }
            Some(locked) if locked.owned_by(lease_id) => {
                sqlx::query!(
                    "UPDATE tabula.tasks SET lease_expires_at = $2, updated_at = $3 WHERE id = $1",
                    task.as_uuid(),
                    expires(now, lease)?,
                    now,
                )
                .execute(&mut *tx)
                .await
                .map_err(backend)?;
                Heartbeat::Extended
            }
            _ => Heartbeat::Lost,
        };
        tx.commit().await.map_err(backend)?;
        Ok(outcome)
    }

    async fn complete(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        done: Completion,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let Some(locked) = lock_task(&mut tx, task.as_uuid(), Wait::Block).await? else {
            return abandon(tx, Settle::LeaseLost).await;
        };
        if !locked.owned_by(lease_id) {
            return abandon(tx, Settle::LeaseLost).await;
        }
        // A job cancelled while its volumes were written must not end up with artifacts: the
        // worker is told the lease is gone, so it deletes them.
        if !locked.runnable() && !done.artifacts.is_empty() {
            cancel_leased(&mut tx, task.as_uuid(), &locked, now).await?;
            tx.commit().await.map_err(backend)?;
            return Ok(Settle::LeaseLost);
        }
        let phase = TaskPhase::parse(&locked.phase).ok_or_else(|| corrupt(&locked.phase))?;
        let kind = JobKind::parse(&locked.kind).ok_or_else(|| corrupt(&locked.kind))?;
        check_completion(kind, phase, &done)?;
        artifacts::insert_artifacts(&mut tx, locked.job.id, &done.artifacts, now).await?;
        if let Some(key) = &done.part_key {
            record_part_key(&mut tx, locked.job.id, key).await?;
        }
        if let Some(identifiers) = &done.identifiers {
            record_identifiers(&mut tx, locked.job.id, identifiers).await?;
        }
        if let Some(part) = &done.part {
            sqlx::query!(
                "INSERT INTO tabula.parts
                     (task_id, job_id, blob_key, sha256, rows, bytes, tenant_id, store)
                 VALUES ($1, $2, $3, $4, $5, $6, (SELECT tenant_id FROM tabula.jobs WHERE id = $2),
                         $7)
                 ON CONFLICT (task_id) DO UPDATE
                 SET blob_key = EXCLUDED.blob_key, sha256 = EXCLUDED.sha256,
                     rows = EXCLUDED.rows, bytes = EXCLUDED.bytes, store = EXCLUDED.store",
                task.as_uuid(),
                locked.job.id,
                part.blob_key,
                part.sha256,
                to_i64(part.rows),
                to_i64(part.bytes),
                part.store.as_str(),
            )
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
        }
        sqlx::query!(
            "UPDATE tabula.tasks
             SET status = 'done', lease_owner = NULL, lease_id = NULL, lease_expires_at = NULL,
                 updated_at = $2
             WHERE id = $1",
            task.as_uuid(),
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let mut enqueued = 0i64;
        if locked.runnable() {
            for next in &done.next {
                if insert_new_task(&mut tx, next, &locked, now).await? {
                    enqueued += 1;
                }
            }
        }
        sqlx::query!(
            "UPDATE tabula.jobs
             SET tasks_done = tasks_done + 1, tasks_total = tasks_total + $2,
                 in_flight = in_flight - 1, updated_at = $3
             WHERE id = $1",
            locked.job.id,
            enqueued,
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        if locked.runnable() && advance(&mut tx, &locked, phase, now).await? {
            enqueued += 1;
        }
        if enqueued > 0 {
            notify(&mut tx, locked.job.id).await?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(Settle::Applied)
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
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let Some(locked) = lock_task(&mut tx, task.as_uuid(), Wait::Block).await? else {
            return abandon(tx, Settle::LeaseLost).await;
        };
        if !locked.owned_by(lease_id) {
            return abandon(tx, Settle::LeaseLost).await;
        }
        if !locked.runnable() {
            // Requeueing would strand the task: the claim never takes tasks of an ended job.
            cancel_leased(&mut tx, task.as_uuid(), &locked, now).await?;
        } else if kind == FailureKind::NotReady {
            self.defer(&mut tx, task.as_uuid(), &locked, message, not_before, now)
                .await?;
        } else if kind == FailureKind::Permanent || locked.attempts >= locked.max_attempts {
            fail_final(&mut tx, task.as_uuid(), &locked, message, now).await?;
        } else {
            let backoff = expires(now, self.backoff(locked.attempts))?;
            let retry_at = backoff.max(self.hinted(not_before, now)?.unwrap_or(backoff));
            requeue(
                &mut tx,
                task.as_uuid(),
                &locked,
                Some(message),
                retry_at,
                now,
            )
            .await?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(Settle::Applied)
    }

    async fn release(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let Some(locked) = lock_task(&mut tx, task.as_uuid(), Wait::Block).await? else {
            return abandon(tx, Settle::LeaseLost).await;
        };
        if !locked.owned_by(lease_id) {
            return abandon(tx, Settle::LeaseLost).await;
        }
        if locked.runnable() {
            requeue(&mut tx, task.as_uuid(), &locked, None, now, now).await?;
            sqlx::query!(
                "UPDATE tabula.tasks SET attempts = GREATEST(attempts - 1, 0) WHERE id = $1",
                task.as_uuid(),
            )
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            notify(&mut tx, locked.job.id).await?;
        } else {
            cancel_leased(&mut tx, task.as_uuid(), &locked, now).await?;
        }
        tx.commit().await.map_err(backend)?;
        Ok(Settle::Applied)
    }

    async fn reap(&self, now: OffsetDateTime) -> Result<ReapReport, StoreError> {
        // Queued tasks a cancel skipped because a claim held them; see `cancel_queued`. The job
        // row is share-locked too: `retry_job` locks it before requeueing, so a retry either
        // waits for this cancel and requeues the task, or holds the job and the task is skipped.
        let stranded = sqlx::query!(
            "UPDATE tabula.tasks SET status = 'cancelled', updated_at = $1
             WHERE id IN (
                 SELECT t.id FROM tabula.tasks t JOIN tabula.jobs j ON j.id = t.job_id
                 WHERE t.status = 'queued' AND j.status NOT IN ('queued', 'running')
                   AND NOT (j.status = 'succeeded' AND t.phase = 'deliver' AND NOT j.delivery_withdrawn)
                 FOR UPDATE OF t SKIP LOCKED
                 FOR SHARE OF j SKIP LOCKED
             )",
            now,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        let mut report = ReapReport {
            cancelled: stranded.rows_affected(),
            ..ReapReport::default()
        };
        let mut after: Option<OffsetDateTime> = None;
        loop {
            // Unlocked read; each candidate is re-checked under `SKIP LOCKED` locks, so the reap
            // never waits behind a claim or a settle.
            let batch = sqlx::query!(
                "SELECT id, lease_expires_at AS \"expires!\" FROM tabula.tasks
                 WHERE status = 'leased' AND lease_expires_at < $1
                   AND ($2::timestamptz IS NULL OR lease_expires_at >= $2)
                 ORDER BY lease_expires_at, id
                 LIMIT $3",
                now,
                after,
                REAP_BATCH,
            )
            .fetch_all(&self.pool)
            .await
            .map_err(backend)?;
            let full = i64::try_from(batch.len()).unwrap_or(i64::MAX) >= REAP_BATCH;
            let mut progressed = false;
            for row in &batch {
                progressed |= self.reap_one(row.id, now, &mut report).await?;
            }
            match batch.last() {
                Some(last) if full && (progressed || after != Some(last.expires)) => {
                    after = Some(last.expires);
                }
                _ => break,
            }
        }
        Ok(report)
    }

    async fn cancel_job(&self, job: JobId, now: OffsetDateTime) -> Result<(), StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let row = sqlx::query!(
            "SELECT kind, status FROM tabula.jobs WHERE id = $1 FOR UPDATE",
            job.as_uuid(),
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(row) = row else {
            return Err(StoreError::JobNotFound(job));
        };
        // An erasure is created in the transaction that freezes its subject, so every erasure is
        // past its freeze: cancelling one would leave the account frozen with nothing to finish
        // it. A failed one is retried by an operator instead.
        if row.kind == JobKind::Erase.as_str() {
            return Err(StoreError::NotCancellable(job));
        }
        let status = JobStatus::parse(&row.status).ok_or_else(|| corrupt(&row.status))?;
        if !status.is_terminal() {
            sqlx::query!(
                "UPDATE tabula.jobs SET status = 'cancelled', finished_at = $2, updated_at = $2
                 WHERE id = $1",
                job.as_uuid(),
                now,
            )
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            cancel_queued(&mut tx, job.as_uuid(), now).await?;
        }
        tx.commit().await.map_err(backend)
    }

    async fn job(&self, job: JobId) -> Result<Option<JobRecord>, StoreError> {
        self.job_record(job).await
    }

    async fn parts(&self, job: JobId) -> Result<Vec<JobPart>, StoreError> {
        let rows = sqlx::query!(
            "SELECT t.section, t.seq, p.store, p.blob_key, p.sha256, p.rows, p.bytes
             FROM tabula.parts p JOIN tabula.tasks t ON t.id = p.task_id
             WHERE p.job_id = $1
             ORDER BY t.section, t.seq",
            job.as_uuid(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|r| {
                Ok(JobPart {
                    section: r
                        .section
                        .ok_or_else(|| corrupt("a part's task names no section"))?,
                    seq: u32::try_from(r.seq).map_err(corrupt)?,
                    record: PartRecord {
                        store: StoreId::new(r.store).map_err(corrupt)?,
                        blob_key: r.blob_key,
                        sha256: r.sha256,
                        rows: to_u64(r.rows),
                        bytes: to_u64(r.bytes),
                    },
                })
            })
            .collect()
    }

    async fn blob_sweeps_due(
        &self,
        delay: Duration,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<BlobSweep>, StoreError> {
        let rows = sqlx::query!(
            "SELECT id, blob_sweeps FROM tabula.jobs
             WHERE finished_at IS NOT NULL AND blob_sweeps < $1
               AND finished_at <= $2::timestamptz - make_interval(secs => $3::float8 * (blob_sweeps + 1))
               AND (blob_sweep_retry_at IS NULL OR blob_sweep_retry_at <= $2::timestamptz)
             ORDER BY finished_at
             LIMIT $4",
            i32::try_from(BLOB_SWEEPS).unwrap_or(i32::MAX),
            now,
            delay.as_secs_f64(),
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|r| {
                Ok(BlobSweep {
                    job: JobId::from_uuid(r.id),
                    done: u32::try_from(r.blob_sweeps).map_err(|_| corrupt(r.blob_sweeps))?,
                })
            })
            .collect()
    }

    async fn begin_blob_sweep(
        &self,
        sweep: BlobSweep,
        hold: Duration,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        // The row lock serialises this with `resume_failed_assembly`, which needs no sweep to
        // have begun, and `retry_job`, which waits out `blob_sweep_until`. A sweep another
        // worker holds is not reserved twice: its record would end the hold while this delete
        // still ran.
        let begun = sqlx::query!(
            "UPDATE tabula.jobs SET blob_sweep_begun = true, blob_sweep_until = $4, updated_at = $3
             WHERE id = $1 AND blob_sweeps = $2 AND finished_at IS NOT NULL
               AND (blob_sweep_until IS NULL OR blob_sweep_until <= $3)",
            sweep.job.as_uuid(),
            i32::try_from(sweep.done).unwrap_or(i32::MAX),
            now,
            expires(now, hold)?,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?
        .rows_affected();
        Ok(begun > 0)
    }

    async fn record_blob_sweep(
        &self,
        sweep: BlobSweep,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        // Compared, not incremented blindly: two workers that ran the same sweep record it once.
        sqlx::query!(
            "UPDATE tabula.jobs
             SET blob_sweeps = blob_sweeps + 1, blob_sweep_retry_at = NULL,
                 blob_sweep_until = NULL, updated_at = $3
             WHERE id = $1 AND blob_sweeps = $2 AND finished_at IS NOT NULL",
            sweep.job.as_uuid(),
            i32::try_from(sweep.done).unwrap_or(i32::MAX),
            now,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn defer_blob_sweep(
        &self,
        sweep: BlobSweep,
        delay: Duration,
        now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        let retry_at = expires(now, delay)?;
        sqlx::query!(
            "UPDATE tabula.jobs SET blob_sweep_retry_at = $3, blob_sweep_until = NULL
             WHERE id = $1 AND blob_sweeps = $2",
            sweep.job.as_uuid(),
            i32::try_from(sweep.done).unwrap_or(i32::MAX),
            retry_at,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn end_subject_exports(
        &self,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<JobId>, StoreError> {
        // Before reading the statuses: a failed export could otherwise be resumed or retried
        // over the erased subject's parts. A resume that wins leaves its job running, which the
        // cancel below then ends.
        self.withdraw_failed_exports(subject, now).await?;
        let jobs = sqlx::query!(
            "SELECT id, status FROM tabula.jobs
             WHERE kind = 'export' AND tenant_id = $2 AND subject_ref = $1 ORDER BY id",
            subject.id(),
            subject.tenant().as_str(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut ended = Vec::with_capacity(jobs.len());
        for job in jobs {
            let id = JobId::from_uuid(job.id);
            let status = JobStatus::parse(&job.status).ok_or_else(|| corrupt(&job.status))?;
            if !status.is_terminal() {
                self.cancel_job(id, now).await?;
            }
            self.purge_artifacts(id, now).await?;
            ended.push(id);
        }
        // A job read as running may have failed before its cancel, which then changed nothing.
        self.withdraw_failed_exports(subject, now).await?;
        Ok(ended)
    }

    async fn begin(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        let tx = self.pool.begin().await.map_err(backend)?;
        Ok(Box::new(self.begin_tx(tx, TxRole::Finalize)))
    }

    async fn forget_subject(
        &self,
        tx: &mut dyn StoreTx,
        subject: &SubjectRef,
    ) -> Result<u64, StoreError> {
        let tx = self.own_tx(tx)?;
        sqlx::query!(
            "DELETE FROM tabula.download_tickets WHERE tenant_id = $2 AND subject_ref = $1",
            subject.id(),
            subject.tenant().as_str(),
        )
        .execute(&mut *tx.tx)
        .await
        .map_err(backend)?;
        sqlx::query!(
            "DELETE FROM tabula.rectifications WHERE tenant_id = $2 AND subject_ref = $1",
            subject.id(),
            subject.tenant().as_str(),
        )
        .execute(&mut *tx.tx)
        .await
        .map_err(backend)?;
        let changed = sqlx::query!(
            "UPDATE tabula.jobs SET subject_ref = NULL, subject_identifiers = '{}'::jsonb
             WHERE tenant_id = $2 AND subject_ref = $1",
            subject.id(),
            subject.tenant().as_str(),
        )
        .execute(&mut *tx.tx)
        .await
        .map_err(backend)?
        .rows_affected();
        Ok(changed)
    }

    async fn complete_finalize(
        &self,
        tx: &mut dyn StoreTx,
        task: TaskId,
        lease_id: LeaseId,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        let store_tx = self.own_tx(tx)?;
        if store_tx.role != TxRole::Finalize {
            return Err(corrupt("a restriction transaction cannot complete a task"));
        }
        let Some(locked) = lock_task(&mut store_tx.tx, task.as_uuid(), Wait::Block).await? else {
            return Ok(Settle::LeaseLost);
        };
        if !locked.owned_by(lease_id) || !locked.runnable() {
            return Ok(Settle::LeaseLost);
        }
        if locked.phase != TaskPhase::Finalize.as_str() {
            return Err(corrupt(format!(
                "a {} task cannot be finalized",
                locked.phase
            )));
        }
        sqlx::query!(
            "UPDATE tabula.tasks
             SET status = 'done', lease_owner = NULL, lease_id = NULL, lease_expires_at = NULL,
                 updated_at = $2
             WHERE id = $1",
            task.as_uuid(),
            now,
        )
        .execute(&mut *store_tx.tx)
        .await
        .map_err(backend)?;
        sqlx::query!(
            "UPDATE tabula.jobs
             SET tasks_done = tasks_done + 1, in_flight = in_flight - 1, updated_at = $2
             WHERE id = $1",
            locked.job.id,
            now,
        )
        .execute(&mut *store_tx.tx)
        .await
        .map_err(backend)?;
        succeed(&mut store_tx.tx, locked.job.id, false, now).await?;
        store_tx.finalized = true;
        Ok(Settle::Applied)
    }

    async fn commit(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let store_tx = self.own_boxed_tx(tx, TxRole::Finalize)?;
        if !store_tx.finalized {
            // Dropping the transaction rolls it back.
            return Err(corrupt(
                "a finalize transaction must complete its task before it commits",
            ));
        }
        store_tx.tx.commit().await.map_err(backend)
    }

    async fn wait_for_work(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        // A second concurrent waiter on the same store sleeps instead of queueing on the lock.
        let Ok(mut guard) = self.listener.try_lock() else {
            tokio::time::sleep_until(deadline).await;
            return;
        };
        if guard.is_none() {
            // Bounded like the wait itself: a stalled connect returns at the deadline.
            let setup = async {
                let mut listener = PgListener::connect_with(&self.pool).await?;
                listener.listen(NOTIFY_CHANNEL).await?;
                Ok::<_, sqlx::Error>(listener)
            };
            if let Ok(Ok(listener)) = tokio::time::timeout_at(deadline, setup).await {
                *guard = Some(listener);
            }
        }
        if let Some(listener) = guard.as_mut() {
            match tokio::time::timeout_at(deadline, listener.recv()).await {
                Ok(Ok(_)) | Err(_) => return,
                // A broken connection is dropped and reconnected next time; sleeping out the
                // rest of the timeout keeps a dead listener from turning into a busy loop.
                Ok(Err(_)) => *guard = None,
            }
        }
        tokio::time::sleep_until(deadline).await;
    }

    async fn record_erasure(
        &self,
        tx: &mut dyn StoreTx,
        entry: &LedgerEntry,
    ) -> Result<(), StoreError> {
        self.record_ledger(tx, entry).await
    }

    async fn erasures(
        &self,
        after: Option<&LedgerEntry>,
        limit: u32,
    ) -> Result<Vec<LedgerEntry>, StoreError> {
        self.ledger_page(after, limit).await
    }

    async fn sweep_erasures(&self, cutoff: OffsetDateTime) -> Result<u64, StoreError> {
        self.sweep_ledger(cutoff).await
    }

    async fn extend_deadline(
        &self,
        job: JobId,
        until: OffsetDateTime,
        reason: &ExtensionReason,
        now: OffsetDateTime,
    ) -> Result<ExtendOutcome, StoreError> {
        self.extend(job, until, reason, now).await
    }

    async fn due_jobs(
        &self,
        before: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<JobRecord>, StoreError> {
        self.due(before, limit).await
    }

    async fn subject_jobs(
        &self,
        subject: &SubjectRef,
        limit: u32,
    ) -> Result<Vec<SubjectJob>, StoreError> {
        sqlx::query_as!(
            SummaryRow,
            "SELECT id, kind, status, error, tasks_total, tasks_done, tenant_id, subject_ref, external_ref,
                    as_of, created_at, finished_at, delivered_at, deadline, original_deadline,
                    deadline_extended_at, extension_reason
             FROM tabula.jobs
             WHERE tenant_id = $1 AND subject_ref = $2
             ORDER BY created_at DESC, id DESC
             LIMIT $3",
            subject.tenant().as_str(),
            subject.id(),
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|row| {
            let summary = row.into_summary()?;
            Ok(SubjectJob {
                record: summary.record,
                created_at: summary.created_at,
                finished_at: summary.finished_at,
            })
        })
        .collect()
    }
}

async fn insert_new_task(
    tx: &mut Transaction<'_, Postgres>,
    task: &NewTask,
    locked: &Locked,
    now: OffsetDateTime,
) -> Result<bool, StoreError> {
    let row = TaskRow {
        id: task.id.as_uuid(),
        phase: task.phase,
        class: task.class.as_str(),
        section: task.section.as_deref(),
        partition: task.partition.as_ref(),
        seq: task.seq,
        level: task.level,
    };
    insert_task(tx, &locked.job, row, now).await
}

#[cfg(test)]
mod tests {
    use sqlx::postgres::PgConnectOptions;

    use super::*;

    /// Pins two pools on one server, one naming no database: Postgres then connects to the
    /// database named like the user, so the identity must say so, or a transaction from one
    /// database could commit through a store on another.
    #[tokio::test]
    async fn an_omitted_database_is_the_users() {
        let base = PgConnectOptions::new_without_pgpass()
            .host("db.internal")
            .port(5432)
            .username("app");
        let implicit = PgPool::connect_lazy_with(base.clone());
        let explicit = PgPool::connect_lazy_with(base.clone().database("app"));
        let other = PgPool::connect_lazy_with(base.database("reports"));
        assert_eq!(database_of(&implicit), database_of(&explicit));
        assert_ne!(database_of(&implicit), database_of(&other));
    }
}
