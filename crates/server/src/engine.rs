//! The server's own workers: the engine's phases (plan, assemble, verify, deliver, finalize)
//! over a registry built from the catalog, rebuilt when the catalog changes, and a second
//! worker that settles the tasks of gone sections.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use tabula_archive::{ArchiveConfig, ArchiveJob, Terms};
use tabula_core::{
    BlobStores, CatalogEntry, ClaimedTask, Clock, GonePolicy, JobPart, JobStore, KeyProvider,
    LedgerKey, LegalHoldStore, NewArtifact, SectionCatalog, SectionError, SectionRegistry,
    SectionSpec, SubjectResolver, WorkerProfile,
};
use tabula_runtime::{ExternalFinalizer, Finisher, PlanGate, RuntimeConfig, Worker};
use tokio::sync::Notify;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;

use crate::remote::{CatalogRegistries, catalog_registries};

/// Assembles exports into volumes with `tabula-archive`. Delivery announces nothing itself:
/// the event outbox's `job.status` webhook tells the host the export is ready.
pub struct ArchiveFinisher {
    registry: SectionRegistry,
    archive: ArchiveConfig,
    terms: Terms,
    keys: Arc<dyn KeyProvider>,
    clock: Arc<dyn Clock>,
}

impl ArchiveFinisher {
    /// Assembles with `archive` and `terms`, naming every section of `registry` in the
    /// manifest.
    pub fn new(
        registry: SectionRegistry,
        archive: ArchiveConfig,
        terms: Terms,
        keys: Arc<dyn KeyProvider>,
        clock: Arc<dyn Clock>,
    ) -> Self {
        Self {
            registry,
            archive,
            terms,
            keys,
            clock,
        }
    }
}

#[async_trait]
impl Finisher for ArchiveFinisher {
    async fn assemble(
        &self,
        task: &ClaimedTask,
        parts: &[JobPart],
        blobs: &BlobStores,
    ) -> Result<Vec<NewArtifact>, SectionError> {
        // `assemble`'s future is not provably `Send` for every lifetime (closures over
        // `&mut PlannedPart<'_>` inside it trip the compiler's higher-ranked check), so it
        // cannot be awaited in this `Send` future. It runs to completion on a blocking thread
        // instead, which assembly, being mostly compression, would mostly occupy anyway.
        let (registry, archive, terms) = (self.registry.clone(), self.archive.clone(), self.terms);
        let (keys, clock, blobs) = (
            Arc::clone(&self.keys),
            Arc::clone(&self.clock),
            blobs.clone(),
        );
        let (parts, task) = (parts.to_vec(), task.clone());
        let runtime = tokio::runtime::Handle::current();
        // When this future is dropped (the worker gave up on the task, and will release its
        // lease), the guard cancels the assembly at its next await, so it stops writing rather
        // than run on beside the next claim's. What it already wrote is under its own lease's
        // prefix, and its completion, fenced by that lease, is never recorded.
        let stop = CancellationToken::new();
        let _stop_on_drop = stop.clone().drop_guard();
        tokio::task::spawn_blocking(move || {
            let job = ArchiveJob {
                job: task.job_id,
                lease: task.lease,
                as_of: task.as_of,
                registry: &registry,
                parts: &parts,
                part_key: task.part_key.as_ref(),
                region: task.region.as_ref(),
            };
            runtime.block_on(async {
                tokio::select! {
                    assembled = tabula_archive::assemble(
                        &archive,
                        job,
                        terms,
                        &blobs,
                        keys.as_ref(),
                        clock.as_ref(),
                    ) => Some(assembled),
                    () = stop.cancelled() => None,
                }
            })
        })
        .await
        .map_err(|_| SectionError::transient("the assembly stopped"))?
        .ok_or_else(|| SectionError::transient("the assembly was cancelled"))?
        .map_err(SectionError::from)
    }

    async fn deliver(&self, _task: &ClaimedTask) -> Result<(), SectionError> {
        Ok(())
    }
}

/// Finalizes an erasure with nothing of the host's to write: in server mode the services erased
/// their own data, and the engine's part (the ledger entry, forgetting the subject) is the
/// worker's.
struct NothingToWrite;

#[async_trait]
impl ExternalFinalizer for NothingToWrite {
    async fn finalize(&self, _task: &ClaimedTask) -> Result<(), SectionError> {
        Ok(())
    }
}

/// What the server's workers run on.
pub struct EngineParts {
    /// The queue.
    pub jobs: Arc<dyn JobStore>,
    /// The registered sections.
    pub catalog: Arc<dyn SectionCatalog>,
    /// Where parts and volumes go.
    pub blobs: BlobStores,
    /// The key-encryption keys.
    pub keys: Arc<dyn KeyProvider>,
    /// The time.
    pub clock: Arc<dyn Clock>,
    /// Records finalized erasures in the ledger, when set.
    pub ledger: Option<Arc<LedgerKey>>,
    /// Finds identifiers the job did not bring, when set.
    pub resolver: Option<Arc<dyn SubjectResolver>>,
    /// The legal holds erasures honour, when set; see
    /// [`Worker::with_legal_holds`](tabula_runtime::Worker::with_legal_holds).
    pub holds: Option<Arc<dyn LegalHoldStore>>,
}

/// Tuning for [`Engine`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct EngineConfig {
    /// The engine worker's classes (the jobs' singleton class, and the light and heavy classes
    /// of any compiled-in work), concurrency and lease. Must not claim a `svc.` class.
    pub profile: WorkerProfile,
    /// The runtime's timings and classes.
    pub runtime: RuntimeConfig,
    /// How volumes are written.
    pub archive: ArchiveConfig,
    /// How long and how often volumes can be downloaded.
    pub terms: Terms,
    /// How often the catalog is read again.
    pub refresh: Duration,
    /// How long a section's service may go without claiming or registering before the section
    /// is marked gone.
    pub gone_after: Duration,
    /// What happens to a gone section's tasks.
    pub gone: GonePolicy,
}

impl EngineConfig {
    /// The engine's settings; the catalog is read every 30 s, and a section is gone after a day
    /// without a claim or registration from its service, its tasks then failing.
    pub fn new(
        profile: WorkerProfile,
        runtime: RuntimeConfig,
        archive: ArchiveConfig,
        terms: Terms,
    ) -> Self {
        Self {
            profile,
            runtime,
            archive,
            terms,
            refresh: Duration::from_secs(30),
            gone_after: Duration::from_hours(24),
            gone: GonePolicy::Fail,
        }
    }
}

/// Why the engine would not start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum EngineError {
    /// The profile claims a remote section's class, which only its service may run.
    #[error("the engine's profile claims the remote class {0}")]
    RemoteClass(String),
}

/// What the running workers were built from: they are rebuilt when it changes.
#[derive(Clone, PartialEq)]
struct Shape(Vec<(SectionSpec, bool)>);

impl Shape {
    fn of(entries: &[CatalogEntry]) -> Self {
        Self(
            entries
                .iter()
                .map(|e| (e.spec.clone(), e.is_live()))
                .collect(),
        )
    }
}

/// Holds a job's plan back while the catalog differs from what the workers were built from:
/// a section that registered since would otherwise be left out of the job for good, and an
/// erasure would succeed without it. Wakes the engine to rebuild at once.
struct CatalogGate {
    catalog: Arc<dyn SectionCatalog>,
    shape: Shape,
    retry: Duration,
    rebuild: Arc<Notify>,
}

#[async_trait]
impl PlanGate for CatalogGate {
    async fn ready(&self, _task: &ClaimedTask) -> Result<(), SectionError> {
        let entries = self.catalog.sections().await.map_err(|err| {
            tracing::error!(error = %err, "tabula could not read the catalog before a plan");
            SectionError::transient("the catalog cannot be read")
        })?;
        if Shape::of(&entries) == self.shape {
            return Ok(());
        }
        self.rebuild.notify_one();
        Err(SectionError::not_ready(
            "the catalog changed: the plan waits for the workers built from it",
            self.retry,
        ))
    }
}

struct Running {
    shape: Shape,
    stop: CancellationToken,
    workers: JoinSet<()>,
}

impl Running {
    async fn stop(mut self) {
        self.stop.cancel();
        while self.workers.join_next().await.is_some() {}
    }
}

/// The server's own workers, kept in step with the catalog.
pub struct Engine {
    parts: EngineParts,
    config: EngineConfig,
    /// Set by a plan that found the catalog changed: rebuild without waiting for the refresh.
    rebuild: Arc<Notify>,
}

impl Engine {
    /// The engine over `parts`.
    ///
    /// # Errors
    /// [`EngineError::RemoteClass`] when the profile claims a `svc.` class.
    pub fn new(parts: EngineParts, config: EngineConfig) -> Result<Self, EngineError> {
        if let Some(class) = config
            .profile
            .classes
            .iter()
            .find(|c| c.as_str().starts_with(tabula_core::REMOTE_CLASS_PREFIX))
        {
            return Err(EngineError::RemoteClass(class.as_str().to_owned()));
        }
        Ok(Self {
            parts,
            config,
            rebuild: Arc::new(Notify::new()),
        })
    }

    /// Runs until `shutdown`: every [`EngineConfig::refresh`] it marks unseen sections gone,
    /// reads the catalog, and when it changed, drains the workers and starts them again on the
    /// new registry.
    ///
    /// Every job's plan reads the catalog first, and waits (unattempted) while it differs from
    /// what the workers were built from, so no job is planned without a section that finished
    /// registering. While the catalog's erase order is invalid, plans wait too.
    pub async fn run(self, shutdown: CancellationToken) {
        let mut running: Option<Running> = None;
        loop {
            let entries = self.catalog().await;
            let shape = entries.as_deref().map(Shape::of);
            if let (Some(entries), Some(shape)) = (entries, shape)
                && running.as_ref().is_none_or(|r| r.shape != shape)
            {
                match catalog_registries(
                    &entries,
                    self.config.gone,
                    Arc::clone(&self.parts.catalog),
                    self.config.refresh,
                ) {
                    Ok(registries) => {
                        if let Some(old) = running.take() {
                            old.stop().await;
                        }
                        tracing::info!(
                            sections = entries.len(),
                            "tabula starts its workers on the catalog"
                        );
                        running = Some(self.start(registries, shape, &shutdown));
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "tabula keeps its workers: the catalog's erase order is invalid");
                    }
                }
            }
            tokio::select! {
                () = shutdown.cancelled() => break,
                () = tokio::time::sleep(self.config.refresh) => {}
                () = self.rebuild.notified() => {}
            }
        }
        if let Some(old) = running {
            old.stop().await;
        }
    }

    /// Marks unseen sections gone and reads the catalog; `None` when the store failed.
    async fn catalog(&self) -> Option<Vec<CatalogEntry>> {
        let now = self.parts.clock.now();
        match self
            .parts
            .catalog
            .mark_gone(now - self.config.gone_after, now)
            .await
        {
            Ok(gone) => {
                for name in gone {
                    tracing::warn!(section = %name, "tabula marked a section gone: no claims");
                }
            }
            Err(err) => tracing::error!(error = %err, "tabula could not mark gone sections"),
        }
        match self.parts.catalog.sections().await {
            Ok(entries) => Some(entries),
            Err(err) => {
                tracing::error!(error = %err, "tabula could not read the catalog");
                None
            }
        }
    }

    fn start(
        &self,
        registries: CatalogRegistries,
        shape: Shape,
        shutdown: &CancellationToken,
    ) -> Running {
        let stop = shutdown.child_token();
        let mut workers = JoinSet::new();
        let p = &self.parts;
        let gate = CatalogGate {
            catalog: Arc::clone(&p.catalog),
            shape: shape.clone(),
            // The rebuild starts at once; the plan is asked again soon after, not a refresh later.
            retry: self.config.refresh.min(Duration::from_secs(1)),
            rebuild: Arc::clone(&self.rebuild),
        };
        let finisher = ArchiveFinisher::new(
            registries.all.clone(),
            self.config.archive.clone(),
            self.config.terms,
            Arc::clone(&p.keys),
            Arc::clone(&p.clock),
        );
        let mut engine = Worker::new(
            Arc::clone(&p.jobs),
            p.blobs.clone(),
            registries.all,
            self.config.profile.clone(),
            Arc::clone(&p.clock),
            self.config.runtime.clone(),
        )
        .with_finisher(Arc::new(finisher))
        .with_part_keys(Arc::clone(&p.keys))
        .with_external_finalizer(Arc::new(NothingToWrite))
        .with_plan_gate(Arc::new(gate));
        if let Some(ledger) = &p.ledger {
            engine = engine.with_erasure_ledger(Arc::clone(ledger));
        }
        if let Some(resolver) = &p.resolver {
            engine = engine.with_resolver(Arc::clone(resolver));
        }
        if let Some(holds) = &p.holds {
            engine = engine.with_legal_holds(Arc::clone(holds));
        }
        spawn(&mut workers, engine, stop.clone(), "engine");
        if !registries.gone_classes.is_empty() {
            let profile = {
                let mut v = self.config.profile.clone();
                v.classes = registries.gone_classes;
                v.max_task_cost = u64::MAX;
                v
            };
            let settler = Worker::new(
                Arc::clone(&p.jobs),
                p.blobs.clone(),
                registries.gone,
                profile,
                Arc::clone(&p.clock),
                self.config.runtime.clone(),
            )
            .with_part_keys(Arc::clone(&p.keys));
            spawn(&mut workers, settler, stop.clone(), "gone sections");
        }
        Running {
            shape,
            stop,
            workers,
        }
    }
}

fn spawn(set: &mut JoinSet<()>, worker: Worker, stop: CancellationToken, role: &'static str) {
    set.spawn(async move {
        if let Err(err) = worker.run(stop).await {
            tracing::error!(role, error = %err, "tabula's worker would not start");
        }
    });
}
