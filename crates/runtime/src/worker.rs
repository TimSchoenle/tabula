//! The worker loop: claim within the profile, run each task under a heartbeat, settle, shut down.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    BlobClass, BlobError, BlobKey, BlobStores, ClaimedTask, Clock, Completion, EraseContext,
    ErasePolicy, Exemption, ExportPolicy, ExtractContext, FailureKind, Heartbeat, JobKind, JobPart,
    JobStore, KeyProvider, LeaseId, LedgerEntry, LedgerKey, LegalHoldStore, Namespace, NewArtifact,
    NewTask, PlaceRequest, PlanContext, ProfileError, ResolveContext, Section, SectionEraser,
    SectionError, SectionErrorKind, SectionRegistry, Settle, StoreError, StoreTx,
    SubjectIdentifiers, SubjectRef, SubjectResolver, TaskClass, TaskId, TaskPhase, WorkerId,
    WorkerProfile, artifact_prefix,
};
use time::OffsetDateTime;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

use crate::extract::{extract_part, part_key, sections_prefix};
use crate::metrics::{LEASE_LOST, TASK_DEFERRALS, TASK_DURATION, TASK_FAILURES, TASKS_CLAIMED};
use tabula_archive::PartKey;

/// Most ended jobs one pass sweeps; the rest wait for the next pass.
const SWEEP_BATCH: u32 = 32;

/// Reads the wall clock.
#[derive(Clone, Copy, Debug, Default)]
pub struct SystemClock;

impl Clock for SystemClock {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::now_utc()
    }
}

/// Host hooks for the single-task phases whose output format is the host's business.
#[async_trait]
pub trait Finisher: Send + Sync {
    /// Builds the deliverable from the job's extracted parts and returns its volumes to record.
    /// Every blob it writes must be under [`artifact_prefix`] of the claim, in the store `blobs`
    /// places a [`BlobClass::Deliverable`](tabula_core::BlobClass::Deliverable) of the job in,
    /// recorded on each volume: the runtime deletes that prefix when the claim is lost or fails. The parts are deleted once the volumes are
    /// recorded.
    async fn assemble(
        &self,
        task: &ClaimedTask,
        parts: &[JobPart],
        blobs: &BlobStores,
    ) -> Result<Vec<NewArtifact>, SectionError>;

    /// Tells the subject the deliverable is ready. Runs after the job has succeeded; a failure
    /// is retried, and one that persists does not take the deliverable away.
    async fn deliver(&self, task: &ClaimedTask) -> Result<(), SectionError>;
}

/// The default [`Finisher`]: fails both phases permanently, so a host that forgot to configure
/// one gets a failed job instead of one that claims success with nothing delivered.
#[derive(Clone, Copy, Debug, Default)]
struct MissingFinisher;

#[async_trait]
impl Finisher for MissingFinisher {
    async fn assemble(
        &self,
        _task: &ClaimedTask,
        _parts: &[JobPart],
        _blobs: &BlobStores,
    ) -> Result<Vec<NewArtifact>, SectionError> {
        Err(SectionError::permanent(
            "no finisher is configured to assemble",
        ))
    }

    async fn deliver(&self, _task: &ClaimedTask) -> Result<(), SectionError> {
        Err(SectionError::permanent(
            "no finisher is configured to deliver",
        ))
    }
}

/// Host hook for an erasure's last phase: the writes that must commit together with the job's
/// success, in the store's transaction.
#[async_trait]
pub trait Finalizer: Send + Sync {
    /// Runs the host's final writes inside `tx`. Must call [`JobStore::complete_finalize`] with
    /// the claim, in `tx`; the runtime commits `tx` only once that has applied, and an error
    /// rolls everything back.
    async fn finalize(
        &self,
        task: &ClaimedTask,
        store: &dyn JobStore,
        tx: &mut dyn StoreTx,
    ) -> Result<(), SectionError>;

    /// Runs after the transaction committed: work that cannot be part of it, best effort. The
    /// runtime stops waiting after `settle_timeout` and logs it.
    async fn finalized(&self, _task: &ClaimedTask) {}
}

/// Host hook for an erasure's last phase when the host's data is not in the job store's
/// database: another database, another service, a call to an API.
///
/// The host's writes and the job's success cannot commit together there, so the runtime runs
/// them in order: [`ExternalFinalizer::finalize`] first, then, once it returned `Ok`, the job's
/// success (and the erasure ledger entry) in a store transaction of its own. A failure anywhere,
/// a crash between the two, or a lost lease runs the task again, and `finalize` is called again
/// for the same job: it must be idempotent, keyed by [`ClaimedTask::job_id`]. It is called until
/// it reports done.
///
/// The store transaction also clears the subject from the job store's rows
/// ([`JobStore::forget_subject`]), which an in-store [`Finalizer`] does itself if it wants to.
#[async_trait]
pub trait ExternalFinalizer: Send + Sync {
    /// Runs the host's final writes in its own storage, idempotently per `task.job_id`: a write
    /// already made for the job is made again or skipped, never doubled. Return
    /// [`SectionError::not_ready`] to be asked again later (the other system is still working),
    /// a transient error to retry, a permanent one to fail the erasure.
    ///
    /// # Errors
    /// The [`SectionError`] that says how the attempt failed.
    async fn finalize(&self, task: &ClaimedTask) -> Result<(), SectionError>;

    /// Runs after the job's success committed, best effort, as [`Finalizer::finalized`] does.
    async fn finalized(&self, _task: &ClaimedTask) {}
}

/// Which hook finishes an erasure.
#[derive(Clone)]
enum FinalizeHook {
    /// The host's writes share the store's transaction.
    InStore(Arc<dyn Finalizer>),
    /// The host's writes go elsewhere, before the store's transaction.
    External(Arc<dyn ExternalFinalizer>),
}

/// The default [`Finalizer`]: fails permanently, so an erasure on a host that configured none
/// fails instead of succeeding with nothing deleted.
#[derive(Clone, Copy, Debug, Default)]
struct MissingFinalizer;

#[async_trait]
impl Finalizer for MissingFinalizer {
    async fn finalize(
        &self,
        _task: &ClaimedTask,
        _store: &dyn JobStore,
        _tx: &mut dyn StoreTx,
    ) -> Result<(), SectionError> {
        Err(SectionError::permanent(
            "no finalizer is configured to finish an erasure",
        ))
    }
}

/// Runtime settings that are not part of a worker's profile.
///
/// With the `serde` feature it reads from configuration: the classes and `heavy_cost` are
/// required, every timing defaults to the value [`new`](Self::new) gives it and is written as a
/// duration (`15m`). Call [`validate`](Self::validate) after loading.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct RuntimeConfig {
    /// Class given to partitions costing at most `heavy_cost`.
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "tabula_core::config::TaskClassText")
    )]
    pub light_class: TaskClass,
    /// Class given to partitions costing more than `heavy_cost`.
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "tabula_core::config::TaskClassText")
    )]
    pub heavy_class: TaskClass,
    /// The light/heavy threshold, in estimated rows.
    pub heavy_cost: u64,
    /// First idle wait between empty claims; doubles up to `poll_max`.
    #[cfg_attr(
        feature = "serde",
        serde(with = "terrace_scalars::duration", default = "defaults::poll_min")
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub poll_min: Duration,
    /// Longest idle wait between empty claims.
    #[cfg_attr(
        feature = "serde",
        serde(with = "terrace_scalars::duration", default = "defaults::poll_max")
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub poll_max: Duration,
    /// How long in-flight tasks may run on after shutdown before their leases are released.
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "terrace_scalars::duration",
            default = "defaults::shutdown_grace"
        )
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub shutdown_grace: Duration,
    /// Longest wait for one store call that settles a task, so a hung store cannot hang
    /// shutdown.
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "terrace_scalars::duration",
            default = "defaults::settle_timeout"
        )
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub settle_timeout: Duration,
    /// How often this worker repairs expired leases (see [`JobStore::reap`]) and sweeps the
    /// blobs of ended jobs.
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "terrace_scalars::duration",
            default = "defaults::reap_interval"
        )
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub reap_interval: Duration,
    /// Wait after a job ends before each of its blob sweeps (see [`JobStore::blob_sweeps_due`]).
    /// Must be at least twice the lease plus `settle_timeout`, so a writer that lost its lease
    /// has stopped.
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "terrace_scalars::duration",
            default = "defaults::blob_sweep_delay"
        )
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub blob_sweep_delay: Duration,
    /// Longest one job's blob sweep may delete for; a slower one is abandoned and deferred. The
    /// job is held twice as long (see [`JobStore::begin_blob_sweep`]), so a retry never starts
    /// while a delete may still run.
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "terrace_scalars::duration",
            default = "defaults::blob_sweep_timeout"
        )
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub blob_sweep_timeout: Duration,
}

/// The timings [`RuntimeConfig::new`] gives, and configuration falls back to.
mod defaults {
    use std::time::Duration;

    pub(super) const fn poll_min() -> Duration {
        Duration::from_millis(100)
    }
    pub(super) const fn poll_max() -> Duration {
        Duration::from_secs(5)
    }
    pub(super) const fn shutdown_grace() -> Duration {
        Duration::from_secs(30)
    }
    pub(super) const fn settle_timeout() -> Duration {
        Duration::from_secs(10)
    }
    pub(super) const fn reap_interval() -> Duration {
        Duration::from_secs(15)
    }
    pub(super) const fn blob_sweep_delay() -> Duration {
        Duration::from_mins(15)
    }
    pub(super) const fn blob_sweep_timeout() -> Duration {
        Duration::from_mins(10)
    }
}

/// Error returned for [`RuntimeConfig`] timings that cannot work together.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidRuntimeConfig {
    /// A timing that must be positive is zero.
    #[error("{0} must be greater than zero")]
    Zero(&'static str),
    /// The first idle wait is longer than the longest.
    #[error("poll_min ({min:?}) must not exceed poll_max ({max:?})")]
    PollRange {
        /// The configured `poll_min`.
        min: Duration,
        /// The configured `poll_max`.
        max: Duration,
    },
    /// A blob sweep could start while a worker that lost its lease may still write.
    #[error(
        "blob_sweep_delay ({delay:?}) must be at least twice the lease plus settle_timeout ({minimum:?})"
    )]
    SweepDelay {
        /// The configured delay.
        delay: Duration,
        /// The smallest delay that is safe for the profile's lease.
        minimum: Duration,
    },
}

impl RuntimeConfig {
    /// Settings with the given classes and threshold, and default timings.
    #[must_use]
    pub fn new(light_class: TaskClass, heavy_class: TaskClass, heavy_cost: u64) -> Self {
        Self {
            light_class,
            heavy_class,
            heavy_cost,
            poll_min: defaults::poll_min(),
            poll_max: defaults::poll_max(),
            shutdown_grace: defaults::shutdown_grace(),
            settle_timeout: defaults::settle_timeout(),
            reap_interval: defaults::reap_interval(),
            blob_sweep_delay: defaults::blob_sweep_delay(),
            blob_sweep_timeout: defaults::blob_sweep_timeout(),
        }
    }

    /// Checks the timings against each other and against the lease of `profile`. Nothing calls
    /// it implicitly: a host that loads the settings calls it once after loading.
    ///
    /// # Errors
    /// [`InvalidRuntimeConfig::Zero`] for a zero `poll_min`, `settle_timeout`, `reap_interval`
    /// or `blob_sweep_timeout`; [`InvalidRuntimeConfig::PollRange`] when `poll_min` exceeds
    /// `poll_max`; [`InvalidRuntimeConfig::SweepDelay`] when `blob_sweep_delay` is below twice
    /// `profile.lease` plus `settle_timeout`.
    pub fn validate(&self, profile: &WorkerProfile) -> Result<(), InvalidRuntimeConfig> {
        for (name, value) in [
            ("poll_min", self.poll_min),
            ("settle_timeout", self.settle_timeout),
            ("reap_interval", self.reap_interval),
            ("blob_sweep_timeout", self.blob_sweep_timeout),
        ] {
            if value.is_zero() {
                return Err(InvalidRuntimeConfig::Zero(name));
            }
        }
        if self.poll_min > self.poll_max {
            return Err(InvalidRuntimeConfig::PollRange {
                min: self.poll_min,
                max: self.poll_max,
            });
        }
        let minimum = profile
            .lease
            .saturating_mul(2)
            .saturating_add(self.settle_timeout);
        if self.blob_sweep_delay < minimum {
            return Err(InvalidRuntimeConfig::SweepDelay {
                delay: self.blob_sweep_delay,
                minimum,
            });
        }
        Ok(())
    }

    fn class_for(&self, cost: u64) -> TaskClass {
        if cost > self.heavy_cost {
            self.heavy_class.clone()
        } else {
            self.light_class.clone()
        }
    }
}

/// Error returned when a worker cannot start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum WorkerError {
    /// The profile is invalid for the heartbeat the runtime derives from it.
    #[error(transparent)]
    Profile(#[from] ProfileError),
    /// The lease is too short to derive a non-zero heartbeat interval from.
    #[error("lease {0:?} is too short to heartbeat")]
    LeaseTooShort(Duration),
}

/// Asked before a job is planned.
///
/// For a host whose registry can fall behind the sections that exist, such as one built from
/// a catalog that services register into. A plan made from a
/// stale registry would leave a section out of the job for good: an erasure would succeed
/// without it.
#[async_trait]
pub trait PlanGate: Send + Sync {
    /// `Ok` when this worker's registry is current and `task`, a job's root plan, may run.
    /// Return [`SectionError::not_ready`] to hand the plan back unattempted until the registry
    /// caught up.
    ///
    /// # Errors
    /// The [`SectionError`] the plan fails with instead.
    async fn ready(&self, task: &ClaimedTask) -> Result<(), SectionError>;
}

/// One worker process's share of the queue.
pub struct Worker {
    inner: Inner,
}

struct Inner {
    id: WorkerId,
    store: Arc<dyn JobStore>,
    blobs: BlobStores,
    registry: SectionRegistry,
    profile: WorkerProfile,
    clock: Arc<dyn Clock>,
    config: RuntimeConfig,
    finisher: Arc<dyn Finisher>,
    finalizer: FinalizeHook,
    part_keys: Option<Arc<dyn KeyProvider>>,
    resolver: Option<Arc<dyn SubjectResolver>>,
    ledger: Option<Arc<LedgerKey>>,
    holds: Option<Arc<dyn LegalHoldStore>>,
    plan_gate: Option<Arc<dyn PlanGate>>,
}

/// How a task ended, before it is settled with the store.
#[derive(Debug)]
enum Outcome {
    Done(Completion),
    /// How it failed, why, and the earliest the source wants to be asked again.
    Failed(FailureKind, String, Option<Duration>),
    /// The lease is gone; another claim owns the task now.
    Lost,
    /// The job ended; the store cancelled the task at the heartbeat.
    Cancelled,
    /// Shutdown outlasted the grace period: hand the lease back.
    Released,
    /// Shutdown outlasted the grace period and the work would not stop: leave the lease to expire.
    Unsettled,
}

/// Why the heartbeat stopped.
#[derive(Debug)]
enum Stop {
    Lost,
    Cancelled,
}

impl Worker {
    /// Builds a worker with a fresh id. `blobs` is one store (an `Arc` of any
    /// [`BlobStore`](tabula_core::BlobStore)) or several placed by a policy ([`BlobStores`]).
    #[must_use]
    pub fn new(
        store: Arc<dyn JobStore>,
        blobs: impl Into<BlobStores>,
        registry: SectionRegistry,
        profile: WorkerProfile,
        clock: Arc<dyn Clock>,
        config: RuntimeConfig,
    ) -> Self {
        let id = WorkerId::new(format!("tabula-worker-{}", uuid::Uuid::now_v7()))
            .unwrap_or_else(|_| unreachable!("a generated worker id is short and non-blank"));
        Self {
            inner: Inner {
                id,
                store,
                blobs: blobs.into(),
                registry,
                profile,
                clock,
                config,
                finisher: Arc::new(MissingFinisher),
                finalizer: FinalizeHook::InStore(Arc::new(MissingFinalizer)),
                part_keys: None,
                resolver: None,
                ledger: None,
                holds: None,
                plan_gate: None,
            },
        }
    }

    /// Sets the assemble/deliver hooks. Without them, assemble and deliver tasks fail.
    #[must_use]
    pub fn with_finisher(mut self, finisher: Arc<dyn Finisher>) -> Self {
        self.inner.finisher = finisher;
        self
    }

    /// Sets the key provider that wraps each export's part key. The extract parts are sealed at
    /// rest under one data key per job, generated when the export is planned; without a provider,
    /// planning an export fails permanently rather than writing personal data in plaintext.
    /// Assembly unwraps the same key, so the finisher needs a provider that opens it.
    #[must_use]
    pub fn with_part_keys(mut self, keys: Arc<dyn KeyProvider>) -> Self {
        self.inner.part_keys = Some(keys);
        self
    }

    /// Sets the resolver that finds a subject's identifiers in the namespaces sections key their
    /// data by. Without one, a job must carry every identifier its sections need, or it fails at
    /// planning. The resolver bounds its own calls: planning waits for it.
    #[must_use]
    pub fn with_resolver(mut self, resolver: Arc<dyn SubjectResolver>) -> Self {
        self.inner.resolver = Some(resolver);
        self
    }

    /// Records every finalised erasure in the store's erasure ledger, under a keyed digest of
    /// the subject, in the finalize transaction. The [`crate::LedgerKeeper`] copies the entries
    /// to the blob store, from which [`crate::reapply_erasures`] erases restored subjects again.
    /// Without a key nothing is recorded, and a restore can bring an erased subject back
    /// unnoticed.
    #[must_use]
    pub fn with_erasure_ledger(mut self, key: Arc<LedgerKey>) -> Self {
        self.inner.ledger = Some(key);
        self
    }

    /// Honours legal holds (Art. 17(3) GDPR) when an erasure is planned. A hold on every section
    /// fails the erasure before anything is deleted, naming the hold; a hold on some sections
    /// leaves them, and every section that must be erased after one of them, in place, and
    /// records each as an [`Exemption`](tabula_core::Exemption) of the job. A held section
    /// removed by a cascade fails the erasure: the cascade would remove it anyway. Without a hold
    /// store every erasure erases every section.
    #[must_use]
    pub fn with_legal_holds(mut self, holds: Arc<dyn LegalHoldStore>) -> Self {
        self.inner.holds = Some(holds);
        self
    }

    /// Sets the erasure's finalize hook, for a host whose writes share the job store's
    /// transaction. Without a hook, finalize tasks fail. Replaces an
    /// [`ExternalFinalizer`] set before.
    #[must_use]
    pub fn with_finalizer(mut self, finalizer: Arc<dyn Finalizer>) -> Self {
        self.inner.finalizer = FinalizeHook::InStore(finalizer);
        self
    }

    /// Sets the erasure's finalize hook, for a host whose writes go to another database or
    /// service; see [`ExternalFinalizer`] for the idempotency it must keep. Replaces a
    /// [`Finalizer`] set before.
    #[must_use]
    pub fn with_external_finalizer(mut self, finalizer: Arc<dyn ExternalFinalizer>) -> Self {
        self.inner.finalizer = FinalizeHook::External(finalizer);
        self
    }

    /// Asks `gate` before every job's plan, export and erasure alike; see [`PlanGate`].
    #[must_use]
    pub fn with_plan_gate(mut self, gate: Arc<dyn PlanGate>) -> Self {
        self.inner.plan_gate = Some(gate);
        self
    }

    /// The id this worker leases tasks under.
    #[must_use]
    pub fn id(&self) -> &WorkerId {
        &self.inner.id
    }

    /// Claims and runs tasks until `shutdown` fires, then drains in-flight tasks.
    ///
    /// # Errors
    /// Returns [`WorkerError`] when the profile is invalid; nothing is claimed then.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), WorkerError> {
        let inner = Arc::new(self.inner);
        let heartbeat = inner.profile.lease / 3;
        if heartbeat.is_zero() {
            return Err(WorkerError::LeaseTooShort(inner.profile.lease));
        }
        inner.profile.validate(heartbeat)?;
        let permits = Arc::new(Semaphore::new(
            usize::try_from(inner.profile.concurrency.get()).unwrap_or(usize::MAX),
        ));
        let release_all = CancellationToken::new();
        let mut tasks = JoinSet::new();
        let mut idle = inner.config.poll_min;
        // Its own tasks, so a worker at full capacity still reaps expired leases, and a slow blob
        // delete cannot hold up the reap.
        let _maintenance = AbortOnDrop(vec![
            periodic(&inner, &shutdown, |inner| async move { inner.reap().await }),
            periodic(&inner, &shutdown, |inner| async move {
                inner.sweep_blobs().await;
            }),
        ]);

        loop {
            while let Some(joined) = tasks.try_join_next() {
                log_join(joined);
            }
            let permit = tokio::select! {
                () = shutdown.cancelled() => break,
                permit = Arc::clone(&permits).acquire_owned() => match permit {
                    Ok(permit) => permit,
                    Err(_) => break,
                },
            };
            let now = inner.clock.now();
            // The store dates the lease from `now`, so the budget counts from before the call.
            let claim_sent = Instant::now();
            let claim = inner.store.claim(&inner.id, &inner.profile, now);
            tokio::pin!(claim);
            let claimed = tokio::select! {
                claimed = &mut claim => claimed,
                () = shutdown.cancelled() => {
                    // Dropping a claim the store already applied would strand its lease and burn
                    // an attempt, so it gets a bounded chance to return and is handed straight
                    // back. If it cannot, its lease expires as the fallback.
                    if let Ok(Ok(Some(task))) =
                        tokio::time::timeout(inner.config.settle_timeout, &mut claim).await
                    {
                        let now = inner.clock.now();
                        inner
                            .settle(task.id, inner.store.release(task.id, task.lease, now))
                            .await;
                    }
                    break;
                }
            };
            match claimed {
                Ok(Some(task)) => {
                    idle = inner.config.poll_min;
                    let inner = Arc::clone(&inner);
                    let release = release_all.clone();
                    tasks.spawn(async move {
                        inner.run_task(task, claim_sent, heartbeat, release).await;
                        drop(permit);
                    });
                    continue;
                }
                Ok(None) => {}
                Err(err) => tracing::warn!(worker = %inner.id, error = %err, "tabula claim failed"),
            }
            drop(permit);
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = inner.store.wait_for_work(idle) => {}
            }
            idle = (idle * 2).min(inner.config.poll_max);
        }

        let drained = tokio::time::timeout(inner.config.shutdown_grace, async {
            while let Some(joined) = tasks.join_next().await {
                log_join(joined);
            }
        })
        .await;
        if drained.is_err() {
            release_all.cancel();
            // Each task stops its work, then settles, within `settle_timeout` apiece; this bounds
            // the whole drain too.
            let released =
                tokio::time::timeout(inner.config.settle_timeout.saturating_mul(3), async {
                    while let Some(joined) = tasks.join_next().await {
                        log_join(joined);
                    }
                })
                .await;
            if released.is_err() {
                tracing::warn!(worker = %inner.id, "tabula tasks did not release in time; their leases will expire");
                tasks.abort_all();
            }
        }
        Ok(())
    }
}

fn log_join(joined: Result<(), tokio::task::JoinError>) {
    if let Err(err) = joined
        && err.is_panic()
    {
        tracing::error!(error = %err, "tabula task runner panicked");
    }
}

/// Spawns `pass` every `reap_interval` until `shutdown`, which also interrupts a pass in flight.
fn periodic<F, Fut>(
    inner: &Arc<Inner>,
    shutdown: &CancellationToken,
    pass: F,
) -> tokio::task::AbortHandle
where
    F: Fn(Arc<Inner>) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = ()> + Send,
{
    let inner = Arc::clone(inner);
    let shutdown = shutdown.clone();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = pass(Arc::clone(&inner)) => {}
            }
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = tokio::time::sleep(inner.config.reap_interval) => {}
            }
        }
    })
    .abort_handle()
}

/// Cancels the work and waits up to `grace` for it to stop. `false` if it is still running.
/// How [`stop_work`] left the work.
#[expect(
    clippy::large_enum_variant,
    reason = "one short-lived value per stopped task, moved straight into its outcome"
)]
enum Stopped {
    /// It had already finished before the abort reached it; this is its result.
    Finished(Result<Completion, SectionError>),
    /// The abort stopped it, or it panicked.
    Aborted,
    /// It did not stop within the grace.
    Running,
}

async fn stop_work(
    work: &mut tokio::task::JoinHandle<Result<Completion, SectionError>>,
    grace: Duration,
) -> Stopped {
    work.abort();
    match tokio::time::timeout(grace, work).await {
        Ok(Ok(result)) => Stopped::Finished(result),
        Ok(Err(_)) => Stopped::Aborted,
        Err(_) => Stopped::Running,
    }
}

/// Aborts the listed tasks when dropped, so cancelling `Worker::run` stops what it spawned.
struct AbortOnDrop(Vec<tokio::task::AbortHandle>);

impl Drop for AbortOnDrop {
    fn drop(&mut self) {
        for handle in &self.0 {
            handle.abort();
        }
    }
}

impl Inner {
    async fn reap(&self) {
        match self.store.reap(self.clock.now()).await {
            Ok(report) if report != tabula_core::ReapReport::default() => {
                tracing::info!(
                    requeued = report.requeued,
                    failed = report.failed,
                    cancelled = report.cancelled,
                    "tabula reaped expired leases"
                );
            }
            Ok(_) => {}
            Err(err) => tracing::warn!(error = %err, "tabula reap failed"),
        }
    }

    /// Deletes the working blobs of ended jobs whose sweep is due, then records each sweep. A
    /// sweep that fails is not recorded, so the next pass retries it.
    async fn sweep_blobs(&self) {
        let due = match self
            .store
            .blob_sweeps_due(self.config.blob_sweep_delay, self.clock.now(), SWEEP_BATCH)
            .await
        {
            Ok(due) => due,
            Err(err) => {
                tracing::warn!(error = %err, "tabula could not list blob sweeps");
                return;
            }
        };
        for sweep in due {
            // Reserved first: a job resumed or retried since it was listed keeps its parts.
            let hold = self.config.blob_sweep_timeout.saturating_mul(2);
            match self
                .store
                .begin_blob_sweep(sweep, hold, self.clock.now())
                .await
            {
                Ok(true) => {}
                Ok(false) => continue,
                Err(err) => {
                    tracing::warn!(job = %sweep.job, error = %err, "tabula could not reserve a blob sweep");
                    continue;
                }
            }
            let deleted = match sections_prefix(sweep.job) {
                // Bounded, so the delete ends well inside the hold `begin_blob_sweep` took.
                Ok(prefix) => tokio::time::timeout(
                    self.config.blob_sweep_timeout,
                    self.blobs.delete_prefix(&prefix),
                )
                .await
                .unwrap_or_else(|_| {
                    Err(BlobError::Io(std::io::Error::other(
                        "the blob sweep timed out",
                    )))
                }),
                Err(err) => {
                    tracing::error!(job = %sweep.job, error = %err, "tabula job has no blob prefix");
                    continue;
                }
            };
            match deleted {
                Ok(_) => {
                    if let Err(err) = self.store.record_blob_sweep(sweep, self.clock.now()).await {
                        tracing::warn!(job = %sweep.job, error = %err, "tabula could not record a blob sweep");
                    }
                }
                Err(err) => {
                    tracing::warn!(job = %sweep.job, error = %err, "tabula blob sweep failed");
                    let deferred = self
                        .store
                        .defer_blob_sweep(sweep, self.config.blob_sweep_delay, self.clock.now())
                        .await;
                    if let Err(err) = deferred {
                        tracing::warn!(job = %sweep.job, error = %err, "tabula could not defer a blob sweep");
                    }
                }
            }
        }
    }

    /// Metric label for a task's section: the registered name, so a bad stored value cannot add
    /// a label value.
    fn section_label(&self, task: &ClaimedTask) -> String {
        match task.section.as_deref() {
            None => "none".to_owned(),
            Some(name) => self
                .registry
                .get(name)
                .map_or_else(|| "unknown".to_owned(), |s| s.name().to_owned()),
        }
    }

    async fn run_task(
        self: Arc<Self>,
        task: ClaimedTask,
        claim_sent: Instant,
        heartbeat: Duration,
        release: CancellationToken,
    ) {
        let started = Instant::now();
        let class = task.class.to_string();
        let section = self.section_label(&task);
        crate::metrics::counter!(TASKS_CLAIMED, "class" => class.clone()).increment(1);
        if claim_sent.elapsed() >= self.profile.lease {
            // The claim answered after its own lease ran out: another worker may already hold
            // the task, so no work starts. The release is fenced by the lease, so it only hands
            // the task back if nobody has reclaimed it.
            tracing::warn!(task = %task.id, "tabula claim arrived after its lease expired");
            crate::metrics::counter!(LEASE_LOST).increment(1);
            let now = self.clock.now();
            self.settle(task.id, self.store.release(task.id, task.lease, now))
                .await;
            return;
        }

        // Work and heartbeat run as separate tasks: a section that blocks its thread cannot
        // starve the heartbeat, and a panic surfaces as a `JoinError` instead of a silent slot.
        // Fired before the work is aborted, for sections whose work outlives an abort.
        let cancel = CancellationToken::new();
        let mut work = tokio::spawn({
            let inner = Arc::clone(&self);
            let task = task.clone();
            let cancel = cancel.clone();
            async move { inner.execute(&task, cancel).await }
        });
        let mut beat = tokio::spawn({
            let inner = Arc::clone(&self);
            let (id, lease) = (task.id, task.lease);
            async move { inner.keep_lease(id, lease, claim_sent, heartbeat).await }
        });

        let _children = AbortOnDrop(vec![work.abort_handle(), beat.abort_handle()]);
        let outcome = self
            .outcome(&task, &mut work, &mut beat, &release, &cancel)
            .await;

        // Work that finished or may still be writing keeps its blobs; any other attempt wrote
        // under its own claim's key, which nothing will record.
        let may_keep_blob = matches!(outcome, Outcome::Done(_) | Outcome::Unsettled);
        let finished = matches!(outcome, Outcome::Done(_));
        let now = self.clock.now();
        let store = self.store.as_ref();
        let settled = match outcome {
            Outcome::Lost => Some(Settle::LeaseLost),
            Outcome::Cancelled => None,
            Outcome::Unsettled => {
                tracing::warn!(task = %task.id, "tabula task did not stop in time; its lease will expire");
                None
            }
            // Finalize settled its task in the transaction it committed.
            Outcome::Done(_) if task.phase == TaskPhase::Finalize => self.finalized(&task).await,
            Outcome::Done(done) => {
                self.settle(task.id, store.complete(task.id, task.lease, done, now))
                    .await
            }
            Outcome::Failed(kind, message, retry_after) => {
                if kind == FailureKind::NotReady {
                    crate::metrics::counter!(TASK_DEFERRALS, "section" => section.clone())
                        .increment(1);
                    tracing::debug!(task = %task.id, error = %message, "tabula task deferred");
                } else {
                    crate::metrics::counter!(TASK_FAILURES, "class" => class.clone()).increment(1);
                    tracing::warn!(
                        task = %task.id,
                        phase = task.phase.as_str(),
                        ?kind,
                        error = %message,
                        "tabula task failed"
                    );
                }
                let not_before =
                    retry_after.and_then(|after| now.checked_add(after.try_into().ok()?));
                self.settle(
                    task.id,
                    store.fail(task.id, task.lease, kind, &message, not_before, now),
                )
                .await
            }
            Outcome::Released => {
                self.settle(task.id, store.release(task.id, task.lease, now))
                    .await
            }
        };
        // Renewed until the settle resolved, so a settle waiting on the store cannot lose the
        // lease to the reaper after the work is done; the settle's own timeout bounds this.
        beat.abort();
        let lost = settled == Some(Settle::LeaseLost);
        if lost {
            crate::metrics::counter!(LEASE_LOST).increment(1);
        }
        let recorded = finished && settled == Some(Settle::Applied);
        self.clean_up(&task, may_keep_blob && !lost, recorded).await;
        crate::metrics::histogram!(TASK_DURATION, "class" => class, "section" => section)
            .record(started.elapsed().as_secs_f64());
    }

    /// Waits for the work to end, the heartbeat to stop, or shutdown to release the task, and
    /// says how it ended.
    async fn outcome(
        &self,
        task: &ClaimedTask,
        work: &mut tokio::task::JoinHandle<Result<Completion, SectionError>>,
        beat: &mut tokio::task::JoinHandle<Stop>,
        release: &CancellationToken,
        cancel: &CancellationToken,
    ) -> Outcome {
        tokio::select! {
            joined = &mut *work => match joined {
                Ok(Ok(done)) => Outcome::Done(done),
                Ok(Err(err)) => Outcome::Failed(failure_kind(&err), err.message, err.retry_after),
                Err(err) => {
                    tracing::error!(task = %task.id, error = %err, "tabula task panicked");
                    Outcome::Failed(FailureKind::Transient, "task panicked".to_owned(), None)
                }
            },
            stop = &mut *beat => {
                // The lease is gone, so no settle follows. The slot is held until the work has
                // stopped, so a section that ignores the abort cannot run beside a new claim on
                // this worker; only shutdown stops the wait.
                cancel.cancel();
                let stopped = stop_work(work, self.config.settle_timeout).await;
                match stopped {
                    // A finalize that returned has committed its task with the host's writes:
                    // the heartbeat saw the lease that commit cleared, so it is done, not lost.
                    Stopped::Finished(Ok(done)) if task.phase == TaskPhase::Finalize => {
                        Outcome::Done(done)
                    }
                    stopped => {
                        if matches!(stopped, Stopped::Running) {
                            tracing::warn!(task = %task.id, "tabula task outlived its lease; holding its slot");
                            tokio::select! {
                                _ = &mut *work => {}
                                () = release.cancelled() => {}
                            }
                        }
                        match stop {
                            Ok(Stop::Cancelled) => Outcome::Cancelled,
                            Ok(Stop::Lost) | Err(_) => Outcome::Lost,
                        }
                    }
                }
            }
            () = release.cancelled() => {
                // Hand the lease back only once the work has stopped writing. Work that had
                // already finished settles as finished instead.
                cancel.cancel();
                match stop_work(work, self.config.settle_timeout).await {
                    Stopped::Finished(Ok(done)) => Outcome::Done(done),
                    Stopped::Finished(Err(_)) | Stopped::Aborted => Outcome::Released,
                    Stopped::Running => Outcome::Unsettled,
                }
            }
        }
    }

    /// Deletes what a settled task leaves behind: its own output unless that may be `kept`, and
    /// the parts an assembly consumed once its volumes are `recorded`.
    async fn clean_up(&self, task: &ClaimedTask, kept: bool, recorded: bool) {
        if !kept {
            self.discard_output(task).await;
        } else if recorded && task.phase == TaskPhase::Assemble {
            self.discard_parts(task).await;
        }
    }

    /// Deletes the blobs this claim wrote, best effort; the sweeps remove anything left.
    async fn discard_output(&self, task: &ClaimedTask) {
        let prefix = match task.phase {
            TaskPhase::Extract => task
                .section
                .as_deref()
                .and_then(|section| part_key(task.job_id, section, task.seq, task.lease).ok()),
            TaskPhase::Assemble => artifact_prefix(task.job_id, task.lease).ok(),
            _ => None,
        };
        if let Some(prefix) = prefix {
            self.discard(task, &prefix).await;
        }
    }

    /// Deletes the parts an assembly has consumed, best effort; the job's blob sweeps remove
    /// anything left.
    async fn discard_parts(&self, task: &ClaimedTask) {
        if let Ok(prefix) = sections_prefix(task.job_id) {
            self.discard(task, &prefix).await;
        }
    }

    async fn discard(&self, task: &ClaimedTask, prefix: &BlobKey) {
        let delete = self.blobs.delete_prefix(prefix);
        match tokio::time::timeout(self.config.settle_timeout, delete).await {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                tracing::warn!(task = %task.id, error = %err, "tabula could not discard blobs");
            }
            Err(_) => tracing::warn!(task = %task.id, "tabula blob discard timed out"),
        }
    }

    /// Runs one settle call under `settle_timeout`, logging failures. `None` if it did not land.
    async fn settle(
        &self,
        task: TaskId,
        call: impl std::future::Future<Output = Result<Settle, StoreError>>,
    ) -> Option<Settle> {
        match tokio::time::timeout(self.config.settle_timeout, call).await {
            Ok(Ok(settled)) => Some(settled),
            Ok(Err(err)) => {
                tracing::warn!(%task, error = %err, "tabula could not settle task; its lease will expire");
                None
            }
            Err(_) => {
                tracing::warn!(%task, "tabula settle timed out; the task's lease will expire");
                None
            }
        }
    }

    /// Extends the lease `interval` after each extension, counting the first from `claimed`, when
    /// the claim was sent. Returns once the lease is lost, the job stopped, or the store has been
    /// unreachable for a whole lease, after which another worker may already hold the task.
    async fn keep_lease(
        &self,
        task: TaskId,
        lease_id: LeaseId,
        claimed: Instant,
        interval: Duration,
    ) -> Stop {
        let mut last_ok = claimed;
        let mut next = claimed + interval;
        loop {
            tokio::time::sleep_until(next).await;
            // The store sets the new expiry from the time it receives the call, so the lease
            // counts from before the call, and a call that hangs past the lease counts as lost.
            let sent = Instant::now();
            let remaining = self.profile.lease.saturating_sub(last_ok.elapsed());
            let now = self.clock.now();
            let call = self
                .store
                .heartbeat(task, lease_id, self.profile.lease, now);
            match tokio::time::timeout(remaining, call).await {
                Err(_) | Ok(Ok(Heartbeat::Lost)) => return Stop::Lost,
                Ok(Ok(Heartbeat::Extended)) => {
                    last_ok = sent;
                    next = sent + interval;
                }
                Ok(Ok(Heartbeat::Cancelled)) => return Stop::Cancelled,
                Ok(Err(err)) => {
                    tracing::warn!(%task, error = %err, "tabula heartbeat failed");
                    let deadline = last_ok + self.profile.lease;
                    if Instant::now() >= deadline {
                        return Stop::Lost;
                    }
                    // Retry a beat later, but not past the deadline, so a fast-failing store is
                    // not called back to back.
                    next = (Instant::now() + interval).min(deadline);
                }
            }
        }
    }

    async fn execute(
        &self,
        task: &ClaimedTask,
        cancel: CancellationToken,
    ) -> Result<Completion, SectionError> {
        match task.phase {
            TaskPhase::Plan => self.plan(task, cancel).await,
            TaskPhase::SectionPlan => self.plan_section(task, cancel).await,
            TaskPhase::Extract => {
                let (section, subject, partition) = self.scoped(task)?;
                let key = part_key(task.job_id, section.name(), task.seq, task.lease)?;
                let sealing = self.unwrap_part_key(task)?;
                let request = PlaceRequest::new(BlobClass::Part, task.job_id)
                    .with_region(task.region.as_ref());
                let (store, blobs) = self.blobs.place(&request).map_err(|err| {
                    tracing::error!(job = %task.job_id, error = %err, "tabula cannot place a part");
                    if matches!(err, BlobError::Unplaceable(_)) {
                        // Placing again gives the same answer: the job's region has no stores.
                        SectionError::permanent(err.to_string())
                    } else {
                        SectionError::transient("no configured blob store takes the part")
                    }
                })?;
                let cx = ExtractContext::new(
                    subject,
                    partition,
                    task.as_of,
                    task.job_id,
                    task.attempts,
                    cancel,
                )
                .with_identifier(identifier_for(section.as_ref(), task)?);
                let extract =
                    extract_part(section.as_ref(), &cx, (store, blobs), key, sealing.as_ref());
                let part = bounded(section.as_ref(), extract).await?;
                Ok(Completion {
                    part: Some(part),
                    ..Completion::default()
                })
            }
            TaskPhase::Erase => {
                let name = task
                    .section
                    .as_deref()
                    .ok_or_else(|| SectionError::permanent("task names no section"))?;
                let eraser = self.eraser_for(name)?;
                let partition = task
                    .partition
                    .as_ref()
                    .ok_or_else(|| SectionError::permanent("task carries no partition"))?;
                let section = self.section_for(name)?;
                let cx = EraseContext::new(
                    subject_of(task)?,
                    task.as_of,
                    task.job_id,
                    task.attempts,
                    cancel,
                )
                .with_identifier(identifier_for(section.as_ref(), task)?);
                // Each batch is its own short transaction; the lease is kept by the heartbeat task
                // between them, and a retry after a lost lease continues where this stopped.
                while bounded(section.as_ref(), eraser.erase(&cx, partition)).await? > 0 {
                    tokio::task::yield_now().await;
                }
                Ok(Completion::default())
            }
            TaskPhase::Verify => self.plan_verification(task).await,
            TaskPhase::SectionVerify => {
                let section = self.section_of(task)?;
                let eraser = self.eraser_for(section.name())?;
                let cx = EraseContext::new(
                    subject_of(task)?,
                    task.as_of,
                    task.job_id,
                    task.attempts,
                    cancel,
                )
                .with_identifier(identifier_for(section.as_ref(), task)?);
                if !bounded(section.as_ref(), eraser.verify_erased(&cx)).await? {
                    return Err(SectionError::transient(format!(
                        "section {} still holds the subject's data",
                        section.name()
                    )));
                }
                Ok(Completion::default())
            }
            TaskPhase::Assemble => {
                let parts = self.store.parts(task.job_id).await.map_err(|err| {
                    tracing::warn!(job = %task.job_id, error = %err, "tabula could not list parts");
                    SectionError::transient("could not list the job's parts")
                })?;
                let artifacts = self.finisher.assemble(task, &parts, &self.blobs).await?;
                Ok(Completion {
                    artifacts,
                    ..Completion::default()
                })
            }
            TaskPhase::Deliver => {
                self.finisher.deliver(task).await?;
                Ok(Completion::default())
            }
            TaskPhase::Finalize => self.finalize(task).await,
        }
    }

    /// Records the erasure in the ledger and runs the host's finalise, in one store transaction,
    /// and commits it. An external finalise runs first, outside the transaction.
    async fn finalize(&self, task: &ClaimedTask) -> Result<Completion, SectionError> {
        if let FinalizeHook::External(hook) = &self.finalizer {
            // Before the transaction opens: the host's call may take long, and must not hold a
            // store transaction open while it does.
            hook.finalize(task).await?;
        }
        let mut tx = self.store.begin().await.map_err(|e| store_failure(&e))?;
        if let Some(key) = &self.ledger {
            let entry = LedgerEntry {
                tenant: subject_of(task)?.tenant().clone(),
                digest: key.digest(subject_of(task)?),
                job: task.job_id,
                erased_at: self.clock.now(),
            };
            self.store
                .record_erasure(tx.as_mut(), &entry)
                .await
                .map_err(|e| store_failure(&e))?;
        }
        // An error drops `tx`, which rolls back the host's writes with the store's.
        match &self.finalizer {
            FinalizeHook::InStore(hook) => {
                hook.finalize(task, self.store.as_ref(), tx.as_mut())
                    .await?;
            }
            FinalizeHook::External(_) => {
                // The host cannot reach this transaction, so the runtime clears the subject from
                // the job store's own rows here, as an in-store finalizer does itself.
                self.store
                    .forget_subject(tx.as_mut(), subject_of(task)?)
                    .await
                    .map_err(|e| store_failure(&e))?;
                let settled = self
                    .store
                    .complete_finalize(tx.as_mut(), task.id, task.lease, self.clock.now())
                    .await
                    .map_err(|e| store_failure(&e))?;
                if settled == Settle::LeaseLost {
                    // Another claim owns the task and will call the host again, which the host
                    // must tolerate; nothing commits here.
                    return Err(SectionError::transient("the finalize lease was lost"));
                }
            }
        }
        self.store.commit(tx).await.map_err(|e| store_failure(&e))?;
        Ok(Completion::default())
    }

    /// A finalise settled its task in the transaction it committed; runs the after-commit hook,
    /// for at most `settle_timeout`, so a hook that hangs cannot hold the slot. The erasure has
    /// committed either way and is never retried.
    async fn finalized(&self, task: &ClaimedTask) -> Option<Settle> {
        let hook = async {
            match &self.finalizer {
                FinalizeHook::InStore(hook) => hook.finalized(task).await,
                FinalizeHook::External(hook) => hook.finalized(task).await,
            }
        };
        if tokio::time::timeout(self.config.settle_timeout, hook)
            .await
            .is_err()
        {
            tracing::warn!(task = %task.id, "tabula after-commit hook timed out; the erasure stands");
        }
        Some(Settle::Applied)
    }

    /// Starts an export: one [`TaskPhase::SectionPlan`] task per exported section, each in the
    /// section's class, and the key the export's parts are sealed with.
    ///
    /// A retried plan re-enqueues the same `(section, seq)` slots, which the store ignores.
    ///
    /// Fails permanently, before any section runs, when an exported section keys its data by a
    /// namespace the job has no identifier in, and the resolver cannot find one.
    async fn plan(
        &self,
        task: &ClaimedTask,
        cancel: CancellationToken,
    ) -> Result<Completion, SectionError> {
        if let Some(gate) = &self.plan_gate {
            gate.ready(task).await?;
        }
        if task.kind == JobKind::Erase {
            return self.plan_erasure(task, cancel).await;
        }
        subject_of(task)?;
        let exported: Vec<_> = self
            .registry
            .iter()
            .filter(|section| section.export_policy() == ExportPolicy::Exported)
            .cloned()
            .collect();
        let identifiers = self.resolve(task, &exported, cancel).await?;
        let next = exported
            .into_iter()
            .map(|section| NewTask {
                id: TaskId::new(),
                phase: TaskPhase::SectionPlan,
                class: section
                    .task_class(1)
                    .unwrap_or_else(|| self.config.class_for(1)),
                section: Some(section.name().to_owned()),
                partition: None,
                seq: 0,
                level: 0,
            })
            .collect();
        // A re-plan after a retry keeps the key the parts already written are sealed with.
        let part_key = if task.part_key.is_none() {
            let (_, wrapped) = PartKey::generate(self.part_keys()?.as_ref(), task.job_id)
                .map_err(|e| SectionError::transient(format!("part key: {e}")))?;
            Some(wrapped)
        } else {
            None
        };
        Ok(Completion {
            next,
            part_key,
            identifiers,
            ..Completion::default()
        })
    }

    /// The job's identifiers plus what the resolver finds for the namespaces `sections` need and
    /// the job has none in; `None` when nothing was missing. Then checks that every section has
    /// its identifier, so a job that still lacks one fails before any section runs.
    async fn resolve(
        &self,
        task: &ClaimedTask,
        sections: &[Arc<dyn Section>],
        cancel: CancellationToken,
    ) -> Result<Option<SubjectIdentifiers>, SectionError> {
        let wanted: BTreeSet<Namespace> = sections
            .iter()
            .filter_map(|section| section.namespace())
            .filter(|namespace| task.identifiers.get(namespace).is_none())
            .collect();
        let resolved = match &self.resolver {
            Some(resolver) if !wanted.is_empty() => {
                let cx = ResolveContext::new(
                    subject_of(task)?,
                    &task.identifiers,
                    &wanted,
                    task.as_of,
                    task.job_id,
                    cancel,
                );
                let found = resolver.resolve(&cx).await?;
                let merged = task.identifiers.clone().merged(found).map_err(|e| {
                    SectionError::permanent(format!("the resolved identifiers: {e}"))
                })?;
                Some(merged)
            }
            _ => None,
        };
        let identifiers = resolved.as_ref().unwrap_or(&task.identifiers);
        for section in sections {
            identifier_in(section.as_ref(), identifiers)?;
        }
        Ok(resolved)
    }

    /// Asks one section for its partitions and returns one extract task per partition.
    ///
    /// A retried plan re-enqueues the same `(section, seq)` slots, which the store ignores, so
    /// it never duplicates work as long as [`Section::plan`] is deterministic.
    async fn plan_section(
        &self,
        task: &ClaimedTask,
        cancel: CancellationToken,
    ) -> Result<Completion, SectionError> {
        let section = self.section_of(task)?;
        let cx = PlanContext::new(subject_of(task)?, task.as_of, task.job_id, cancel)
            .with_identifier(identifier_for(section.as_ref(), task)?);
        let partitions = bounded(section.as_ref(), section.plan(&cx)).await?;
        let next = partitions
            .into_iter()
            .enumerate()
            .map(|(seq, partition)| {
                Ok(NewTask {
                    id: TaskId::new(),
                    phase: TaskPhase::Extract,
                    class: section
                        .task_class(partition.cost)
                        .unwrap_or_else(|| self.config.class_for(partition.cost)),
                    section: Some(section.name().to_owned()),
                    seq: u32::try_from(seq).map_err(|_| {
                        SectionError::permanent("too many partitions in one section")
                    })?,
                    partition: Some(partition),
                    level: 0,
                })
            })
            .collect::<Result<_, SectionError>>()?;
        Ok(Completion {
            next,
            ..Completion::default()
        })
    }

    fn part_keys(&self) -> Result<&Arc<dyn KeyProvider>, SectionError> {
        self.part_keys.as_ref().ok_or_else(|| {
            SectionError::permanent("no key provider is configured to seal the export's parts")
        })
    }

    /// The key this export's parts are sealed with; `None` for a job planned before parts were
    /// sealed, whose parts stay plaintext.
    fn unwrap_part_key(&self, task: &ClaimedTask) -> Result<Option<PartKey>, SectionError> {
        task.part_key
            .as_ref()
            .map(|wrapped| {
                // Transient: a key ring missing the key that wrapped it is a configuration
                // error the operator can fix before the attempts run out.
                PartKey::unwrap(self.part_keys()?.as_ref(), task.job_id, wrapped)
                    .map_err(|e| SectionError::transient(format!("part key: {e}")))
            })
            .transpose()
    }

    /// Ends the subject's exports, then returns one erase task per section with an eraser,
    /// level by level in the registry's erase order.
    ///
    /// Every section that is erased (`Explicit`, `External`, `Cascade`) must have an eraser, and
    /// every section with an eraser an identifier in its namespace, if it names one; both are
    /// checked before anything is deleted. A `RetainedPseudonymised` section gets a task only if
    /// it declares an eraser, that is, something to pseudonymise.
    async fn plan_erasure(
        &self,
        task: &ClaimedTask,
        cancel: CancellationToken,
    ) -> Result<Completion, SectionError> {
        let subject = subject_of(task)?;
        for section in self.registry.iter() {
            match section.erase_policy() {
                ErasePolicy::Explicit
                | ErasePolicy::External { .. }
                | ErasePolicy::Processor { .. }
                | ErasePolicy::Cascade => {
                    self.eraser_for(section.name())?;
                }
                ErasePolicy::RetainedPseudonymised { .. } => {}
                _ => {
                    return Err(SectionError::permanent(format!(
                        "section {} has an erase policy this engine does not know",
                        section.name()
                    )));
                }
            }
        }
        let erased = self
            .registry
            .erase_levels()
            .iter()
            .flatten()
            .map(|name| self.section_for(name))
            .collect::<Result<Vec<_>, _>>()?;
        let exemptions = self.exemptions_for(subject).await?;
        let identifiers = self.resolve(task, &erased, cancel).await?;
        self.end_exports(subject).await?;
        if let Some(holds) = &self.holds {
            let list: Vec<Exemption> = exemptions.values().cloned().collect();
            let recorded = holds
                .record_exemptions(task.id, task.lease, &list, self.clock.now())
                .await
                .map_err(|e| store_failure(&e))?;
            if !recorded {
                // Another attempt holds the plan now; its exemptions stand.
                return Err(SectionError::transient(
                    "the plan lost its lease before recording exemptions",
                ));
            }
        }
        let mut next = Vec::new();
        for (level, names) in self.registry.erase_levels().iter().enumerate() {
            let level = u32::try_from(level)
                .map_err(|_| SectionError::permanent("too many erase levels"))?;
            for name in names.iter().filter(|name| !exemptions.contains_key(*name)) {
                next.push(NewTask {
                    id: TaskId::new(),
                    phase: TaskPhase::Erase,
                    class: self
                        .registry
                        .get(name)
                        .and_then(|section| section.task_class(1))
                        .unwrap_or_else(|| self.config.class_for(1)),
                    section: Some(name.clone()),
                    partition: Some(tabula_core::Partition {
                        bounds: serde_json::json!({}),
                        cost: 1,
                    }),
                    seq: 0,
                    level,
                });
            }
        }
        Ok(Completion {
            next,
            identifiers,
            ..Completion::default()
        })
    }

    /// The sections the subject's active legal holds keep, each with the hold that keeps it:
    /// the held sections, then every section that must be erased after a held one, until none
    /// is added. Fails permanently for a hold on every section, and for a held section removed
    /// by a cascade.
    async fn exemptions_for(
        &self,
        subject: &SubjectRef,
    ) -> Result<BTreeMap<String, Exemption>, SectionError> {
        let Some(store) = &self.holds else {
            return Ok(BTreeMap::new());
        };
        let holds = store
            .active_holds(subject, self.clock.now())
            .await
            .map_err(|e| store_failure(&e))?;
        if let Some(hold) = holds.iter().find(|hold| hold.covers_all()) {
            return Err(SectionError::permanent(format!(
                "the subject is under legal hold {} ({}); nothing was erased",
                hold.id, hold.basis
            )));
        }
        let mut exempt = BTreeMap::new();
        for hold in &holds {
            // A section without an eraser has nothing erased and needs no exemption.
            let held = self
                .registry
                .iter()
                .filter(|s| hold.covers(s.name()) && self.registry.eraser(s.name()).is_some());
            for section in held {
                exempt
                    .entry(section.name().to_owned())
                    .or_insert_with(|| Exemption {
                        section: section.name().to_owned(),
                        hold: hold.id,
                        basis: hold.basis,
                    });
            }
        }
        // A section erased after a held one would remove or orphan what the hold keeps.
        loop {
            let added: Vec<Exemption> = self
                .registry
                .erase_levels()
                .iter()
                .flatten()
                .filter(|name| !exempt.contains_key(*name))
                .filter_map(|name| {
                    let eraser = self.registry.eraser(name)?;
                    let held = eraser.after().iter().find_map(|a| exempt.get(*a))?;
                    Some(Exemption {
                        section: name.clone(),
                        ..held.clone()
                    })
                })
                .collect();
            if added.is_empty() {
                break;
            }
            for exemption in added {
                exempt.insert(exemption.section.clone(), exemption);
            }
        }
        // A Cascade section loses its rows to another section's erase, which skipping its own
        // erase task does not stop: held directly or through `after`, it cannot be kept.
        let cascaded = exempt.values().find(|e| {
            self.registry
                .get(&e.section)
                .is_some_and(|s| matches!(s.erase_policy(), ErasePolicy::Cascade))
        });
        if let Some(e) = cascaded {
            return Err(SectionError::permanent(format!(
                "legal hold {} keeps section {}, which a cascade removes with another section; \
                 hold every section, or the section it cascades from",
                e.hold, e.section
            )));
        }
        Ok(exempt)
    }

    /// One [`TaskPhase::SectionVerify`] task per section whose data must be gone, each in the
    /// section's class. A section the erasure left for a legal hold is not verified.
    async fn plan_verification(&self, task: &ClaimedTask) -> Result<Completion, SectionError> {
        let exempt: BTreeSet<String> = match &self.holds {
            Some(holds) => holds
                .exemptions(task.job_id)
                .await
                .map_err(|e| store_failure(&e))?
                .into_iter()
                .map(|e| e.section)
                .collect(),
            None => BTreeSet::new(),
        };
        let next = self
            .registry
            .iter()
            .filter(|section| verifies(section.as_ref()) && !exempt.contains(section.name()))
            .map(|section| NewTask {
                id: TaskId::new(),
                phase: TaskPhase::SectionVerify,
                class: section
                    .task_class(1)
                    .unwrap_or_else(|| self.config.class_for(1)),
                section: Some(section.name().to_owned()),
                partition: None,
                seq: 0,
                level: 0,
            })
            .collect();
        Ok(Completion {
            next,
            ..Completion::default()
        })
    }

    /// Cancels the subject's running exports, makes their artifacts unreadable and deletes
    /// every blob under their jobs. A failed delete fails the plan, which retries it.
    async fn end_exports(&self, subject: &SubjectRef) -> Result<(), SectionError> {
        let jobs = self
            .store
            .end_subject_exports(subject, self.clock.now())
            .await
            .map_err(|e| store_failure(&e))?;
        for job in jobs {
            let prefix = job_prefix(job)?;
            self.blobs.delete_prefix(&prefix).await.map_err(|e| {
                tracing::warn!(%job, error = %e, "tabula could not delete an ended export's blobs");
                SectionError::transient("an ended export's blobs could not be deleted")
            })?;
        }
        Ok(())
    }

    /// The eraser for a section. A section that must be erased but has none registered is a
    /// permanent failure: skipping it would report the subject as erased while its rows remain.
    fn eraser_for(&self, name: &str) -> Result<&Arc<dyn SectionEraser>, SectionError> {
        self.registry.eraser(name).ok_or_else(|| {
            SectionError::permanent(format!("section {name} has no eraser registered"))
        })
    }

    fn section_for(&self, name: &str) -> Result<Arc<dyn Section>, SectionError> {
        self.registry
            .get(name)
            .cloned()
            .ok_or_else(|| SectionError::permanent(format!("section {name} is not registered")))
    }

    fn section_of(&self, task: &ClaimedTask) -> Result<Arc<dyn Section>, SectionError> {
        let name = task
            .section
            .as_deref()
            .ok_or_else(|| SectionError::permanent("task names no section"))?;
        self.section_for(name)
    }

    fn scoped<'t>(
        &self,
        task: &'t ClaimedTask,
    ) -> Result<(Arc<dyn Section>, &'t SubjectRef, &'t tabula_core::Partition), SectionError> {
        let section = self.section_of(task)?;
        let partition = task
            .partition
            .as_ref()
            .ok_or_else(|| SectionError::permanent("task carries no partition"))?;
        Ok((section, subject_of(task)?, partition))
    }
}

/// Runs one section call under the section's [`Section::timeout`], if it sets one.
async fn bounded<T>(
    section: &dyn Section,
    call: impl std::future::Future<Output = Result<T, SectionError>>,
) -> Result<T, SectionError> {
    let Some(limit) = section.timeout() else {
        return call.await;
    };
    tokio::time::timeout(limit, call).await.unwrap_or_else(|_| {
        Err(SectionError::transient(format!(
            "section {} did not finish within {:?}",
            section.name(),
            limit
        )))
    })
}

fn failure_kind(err: &SectionError) -> FailureKind {
    match err.kind {
        SectionErrorKind::Permanent => FailureKind::Permanent,
        SectionErrorKind::Transient => FailureKind::Transient,
        SectionErrorKind::NotReady => FailureKind::NotReady,
    }
}

/// The task's subject identifier in `section`'s namespace; `None` for a section without one.
///
/// A missing identifier is permanent: retrying cannot add it. The message names the section and
/// the namespace, never an identifier.
fn identifier_for<'a>(
    section: &dyn Section,
    task: &'a ClaimedTask,
) -> Result<Option<&'a str>, SectionError> {
    identifier_in(section, &task.identifiers)
}

/// As [`identifier_for`], from `identifiers`.
fn identifier_in<'a>(
    section: &dyn Section,
    identifiers: &'a SubjectIdentifiers,
) -> Result<Option<&'a str>, SectionError> {
    let Some(namespace) = section.namespace() else {
        return Ok(None);
    };
    identifiers.get(&namespace).map(Some).ok_or_else(|| {
        SectionError::permanent(format!(
            "section {} keys its data by namespace {namespace}, and the job has no identifier in it",
            section.name()
        ))
    })
}

fn subject_of(task: &ClaimedTask) -> Result<&SubjectRef, SectionError> {
    task.subject
        .as_ref()
        .ok_or_else(|| SectionError::permanent("job has no data subject"))
}

/// Sections whose data must be gone before the final delete: those no foreign-key cascade can
/// reach. Cascaded data goes with that delete, and retained data stays by design.
fn verifies(section: &dyn Section) -> bool {
    matches!(
        section.erase_policy(),
        ErasePolicy::Explicit | ErasePolicy::External { .. } | ErasePolicy::Processor { .. }
    )
}

/// Everything a job wrote to the blob store.
fn job_prefix(job: tabula_core::JobId) -> Result<BlobKey, SectionError> {
    BlobKey::new(format!("jobs/{job}")).map_err(|e| SectionError::permanent(e.to_string()))
}

/// The detail goes to the log, not to the task: a job's error is shown to operators.
fn store_failure(err: &StoreError) -> SectionError {
    tracing::warn!(error = %err, "tabula store call failed inside a task");
    SectionError::transient("the job store failed")
}
