//! Worker behaviour against an in-memory store: failure paths that need no database.

use std::any::Any;
use std::collections::VecDeque;
use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use base64::Engine as _;
use secrecy::SecretString;
use tabula_archive::AesKeyRing;
use tabula_blob::FsBlobStore;
use tabula_core::{
    BlobKey, BlobStore, BlobStores, BlobSweep, ClaimedTask, Completion, CreateOutcome,
    EraseContext, ErasePolicy, ExportPolicy, ExtractContext, FailureKind, Heartbeat, JobId,
    JobKind, JobPart, JobRecord, JobStore, LeaseId, NewJob, Partition, ReapReport, RowSink,
    Section, SectionEraser, SectionError, SectionInfo, SectionRegistry, Settle, StoreError,
    StoreTx, SubjectRef, TaskClass, TaskId, TaskPhase, WorkerId, WorkerProfile,
};
use tabula_core::{
    ExtendOutcome, ExtensionReason, LedgerEntry, LedgerKey, Namespace, PlanContext, ResolveContext,
    SubjectIdentifiers, SubjectResolver,
};
use tabula_runtime::{ExternalFinalizer, Finalizer, RuntimeConfig, SystemClock, Worker};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

const LEASE: Duration = Duration::from_millis(300);

#[derive(Clone, Copy)]
enum Beat {
    Extend,
    Lost,
    Cancelled,
    Unreachable,
}

#[derive(Debug, Clone, PartialEq)]
enum Call {
    Complete(TaskId),
    Fail(TaskId, FailureKind, String),
    Release(TaskId),
}

struct FakeStore {
    queue: Mutex<VecDeque<ClaimedTask>>,
    calls: Mutex<Vec<Call>>,
    beat: Beat,
    beats: AtomicUsize,
    /// When the current lease runs out, as the store sees it.
    expires: Mutex<Option<Instant>>,
    /// How long a claim takes to answer.
    claim_delay: Duration,
    /// When the last claim was answered, as the store sees it.
    claimed_at: Mutex<Option<Instant>>,
    /// How long a completion takes to apply; when set, a lease that ran out meanwhile is lost,
    /// as in the real store.
    complete_delay: Duration,
    /// What listing a job's parts fails with, if it fails.
    parts_error: Option<String>,
    /// Blob sweeps the next listing returns.
    due: Mutex<Vec<BlobSweep>>,
    /// Blob sweeps the worker recorded.
    swept: Mutex<Vec<BlobSweep>>,
    /// Blob sweeps the worker deferred after a failed delete.
    deferred: Mutex<Vec<BlobSweep>>,
    /// Finalize transactions committed.
    commits: AtomicUsize,
    /// How long a commit holds its thread after it applied, as a slow acknowledgement would.
    commit_hold: Duration,
    /// When set, heartbeats extend the lease until this count is above zero, and only then
    /// answer with `beat`: a section must have started before its lease is lost or cancelled.
    beat_after: Option<Arc<AtomicUsize>>,
    /// The retry hint of the last failure, as `not_before - now`.
    hinted: Mutex<Option<Duration>>,
    /// The phases and classes of the tasks completions enqueued, in order.
    enqueued: Mutex<Vec<(TaskPhase, TaskClass)>>,
    /// The identifiers completions recorded on the job, in order.
    resolved: Mutex<Vec<SubjectIdentifiers>>,
    /// Ledger entries recorded in finalize transactions, committed or not.
    ledger: Mutex<Vec<LedgerEntry>>,
    /// Subjects forgotten in finalize transactions, committed or not.
    forgotten: Mutex<Vec<SubjectRef>>,
}

/// A finalize transaction: only whether its task was completed in it.
struct FakeTx {
    finalized: bool,
}

impl StoreTx for FakeTx {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl FakeStore {
    fn new(tasks: Vec<ClaimedTask>, beat: Beat) -> Arc<Self> {
        Arc::new(Self {
            queue: Mutex::new(tasks.into()),
            calls: Mutex::new(Vec::new()),
            beat,
            beats: AtomicUsize::new(0),
            expires: Mutex::new(None),
            claim_delay: Duration::ZERO,
            claimed_at: Mutex::new(None),
            complete_delay: Duration::ZERO,
            parts_error: None,
            due: Mutex::new(Vec::new()),
            swept: Mutex::new(Vec::new()),
            deferred: Mutex::new(Vec::new()),
            commits: AtomicUsize::new(0),
            commit_hold: Duration::ZERO,
            beat_after: None,
            hinted: Mutex::new(None),
            enqueued: Mutex::new(Vec::new()),
            resolved: Mutex::new(Vec::new()),
            ledger: Mutex::new(Vec::new()),
            forgotten: Mutex::new(Vec::new()),
        })
    }

    /// Answers heartbeats with `beat` only once `started` is above zero.
    fn beat_once_started(
        tasks: Vec<ClaimedTask>,
        beat: Beat,
        started: Arc<AtomicUsize>,
    ) -> Arc<Self> {
        let mut store = Arc::into_inner(Self::new(tasks, beat)).expect("sole owner");
        store.beat_after = Some(started);
        Arc::new(store)
    }

    fn slow_claims(tasks: Vec<ClaimedTask>, claim_delay: Duration) -> Arc<Self> {
        let mut store = Arc::into_inner(Self::new(tasks, Beat::Extend)).expect("sole owner");
        store.claim_delay = claim_delay;
        Arc::new(store)
    }

    fn slow_completions(tasks: Vec<ClaimedTask>, complete_delay: Duration) -> Arc<Self> {
        let mut store = Arc::into_inner(Self::new(tasks, Beat::Extend)).expect("sole owner");
        store.complete_delay = complete_delay;
        Arc::new(store)
    }

    fn failing_parts(tasks: Vec<ClaimedTask>, error: &str) -> Arc<Self> {
        let mut store = Arc::into_inner(Self::new(tasks, Beat::Extend)).expect("sole owner");
        store.parts_error = Some(error.to_owned());
        Arc::new(store)
    }

    fn swept(&self) -> Vec<BlobSweep> {
        self.swept.lock().expect("lock").clone()
    }

    fn calls(&self) -> Vec<Call> {
        self.calls.lock().expect("lock").clone()
    }

    fn record(&self, call: Call) -> Settle {
        self.calls.lock().expect("lock").push(call);
        Settle::Applied
    }
}

#[async_trait]
impl JobStore for FakeStore {
    async fn create_job(&self, _job: NewJob, _now: OffsetDateTime) -> Result<(), StoreError> {
        Ok(())
    }

    async fn create_job_unless_active(
        &self,
        _job: NewJob,
        _now: OffsetDateTime,
    ) -> Result<CreateOutcome, StoreError> {
        Ok(CreateOutcome::Created)
    }

    async fn active_job(
        &self,
        _kind: JobKind,
        _subject: &SubjectRef,
    ) -> Result<Option<JobId>, StoreError> {
        Ok(None)
    }

    async fn claim(
        &self,
        _worker: &WorkerId,
        _profile: &WorkerProfile,
        _now: OffsetDateTime,
    ) -> Result<Option<ClaimedTask>, StoreError> {
        let task = self.queue.lock().expect("lock").pop_front();
        if task.is_some() {
            // Even a zero sleep waits for the next timer tick, ~15 ms on Windows, which pushed
            // the store's stamp that far past the worker's own lease clock.
            if !self.claim_delay.is_zero() {
                tokio::time::sleep(self.claim_delay).await;
            }
            let now = Instant::now();
            *self.claimed_at.lock().expect("lock") = Some(now);
            *self.expires.lock().expect("lock") = Some(now + LEASE);
        }
        Ok(task)
    }

    async fn heartbeat(
        &self,
        _task: TaskId,
        _lease_id: LeaseId,
        _lease: Duration,
        _now: OffsetDateTime,
    ) -> Result<Heartbeat, StoreError> {
        self.beats.fetch_add(1, Ordering::SeqCst);
        if self
            .beat_after
            .as_ref()
            .is_some_and(|started| started.load(Ordering::SeqCst) == 0)
        {
            return Ok(Heartbeat::Extended);
        }
        match self.beat {
            Beat::Extend => {
                // Like the real store, a lease that already ran out is not renewed.
                let mut expires = self.expires.lock().expect("lock");
                if expires.is_some_and(|at| Instant::now() > at) {
                    return Ok(Heartbeat::Lost);
                }
                *expires = Some(Instant::now() + LEASE);
                Ok(Heartbeat::Extended)
            }
            Beat::Lost => Ok(Heartbeat::Lost),
            Beat::Cancelled => Ok(Heartbeat::Cancelled),
            Beat::Unreachable => Err(StoreError::Backend("connection refused".to_owned())),
        }
    }

    async fn complete(
        &self,
        task: TaskId,
        _lease_id: LeaseId,
        done: Completion,
        _now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        self.enqueued
            .lock()
            .expect("lock")
            .extend(done.next.into_iter().map(|next| (next.phase, next.class)));
        if let Some(identifiers) = done.identifiers {
            self.resolved.lock().expect("lock").push(identifiers);
        }
        if !self.complete_delay.is_zero() {
            tokio::time::sleep(self.complete_delay).await;
            let expired = self
                .expires
                .lock()
                .expect("lock")
                .is_some_and(|at| Instant::now() > at);
            if expired {
                return Ok(Settle::LeaseLost);
            }
        }
        Ok(self.record(Call::Complete(task)))
    }

    async fn fail(
        &self,
        task: TaskId,
        _lease_id: LeaseId,
        kind: FailureKind,
        message: &str,
        not_before: Option<OffsetDateTime>,
        now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        *self.hinted.lock().expect("lock") =
            not_before.and_then(|at| Duration::try_from(at - now).ok());
        Ok(self.record(Call::Fail(task, kind, message.to_owned())))
    }

    async fn release(
        &self,
        task: TaskId,
        _lease_id: LeaseId,
        _now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        Ok(self.record(Call::Release(task)))
    }

    async fn reap(&self, _now: OffsetDateTime) -> Result<ReapReport, StoreError> {
        Ok(ReapReport::default())
    }

    async fn cancel_job(&self, _job: JobId, _now: OffsetDateTime) -> Result<(), StoreError> {
        Ok(())
    }

    async fn job(&self, _job: JobId) -> Result<Option<JobRecord>, StoreError> {
        Ok(None)
    }

    async fn parts(&self, _job: JobId) -> Result<Vec<JobPart>, StoreError> {
        match &self.parts_error {
            Some(error) => Err(StoreError::Backend(error.clone())),
            None => Ok(Vec::new()),
        }
    }

    async fn blob_sweeps_due(
        &self,
        _delay: Duration,
        _now: OffsetDateTime,
        _limit: u32,
    ) -> Result<Vec<BlobSweep>, StoreError> {
        Ok(std::mem::take(&mut *self.due.lock().expect("lock")))
    }

    async fn begin_blob_sweep(
        &self,
        _sweep: BlobSweep,
        _hold: Duration,
        _now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        Ok(true)
    }

    async fn record_blob_sweep(
        &self,
        sweep: BlobSweep,
        _now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        self.swept.lock().expect("lock").push(sweep);
        Ok(())
    }

    async fn defer_blob_sweep(
        &self,
        sweep: BlobSweep,
        _delay: Duration,
        _now: OffsetDateTime,
    ) -> Result<(), StoreError> {
        self.deferred.lock().expect("lock").push(sweep);
        Ok(())
    }

    async fn end_subject_exports(
        &self,
        _subject: &SubjectRef,
        _now: OffsetDateTime,
    ) -> Result<Vec<JobId>, StoreError> {
        Ok(Vec::new())
    }

    async fn begin(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        Ok(Box::new(FakeTx { finalized: false }))
    }

    async fn forget_subject(
        &self,
        _tx: &mut dyn StoreTx,
        subject: &SubjectRef,
    ) -> Result<u64, StoreError> {
        self.forgotten.lock().expect("lock").push(subject.clone());
        Ok(1)
    }

    async fn complete_finalize(
        &self,
        tx: &mut dyn StoreTx,
        _task: TaskId,
        _lease_id: LeaseId,
        _now: OffsetDateTime,
    ) -> Result<Settle, StoreError> {
        let tx = tx
            .as_any()
            .downcast_mut::<FakeTx>()
            .ok_or_else(|| StoreError::Corrupt("foreign transaction".to_owned()))?;
        tx.finalized = true;
        Ok(Settle::Applied)
    }

    async fn commit(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let tx = tx
            .into_any()
            .downcast::<FakeTx>()
            .map_err(|_| StoreError::Corrupt("foreign transaction".to_owned()))?;
        if !tx.finalized {
            return Err(StoreError::Corrupt("not finalized".to_owned()));
        }
        self.commits.fetch_add(1, Ordering::SeqCst);
        if !self.commit_hold.is_zero() {
            #[expect(
                clippy::disallowed_methods,
                reason = "stands in for a commit whose acknowledgement holds its thread"
            )]
            std::thread::sleep(self.commit_hold);
        }
        Ok(())
    }

    async fn wait_for_work(&self, timeout: Duration) {
        tokio::time::sleep(timeout).await;
    }

    async fn record_erasure(
        &self,
        tx: &mut dyn StoreTx,
        entry: &LedgerEntry,
    ) -> Result<(), StoreError> {
        tx.as_any()
            .downcast_mut::<FakeTx>()
            .ok_or_else(|| StoreError::Corrupt("foreign transaction".to_owned()))?;
        self.ledger.lock().expect("lock").push(entry.clone());
        Ok(())
    }

    async fn erasures(
        &self,
        _after: Option<&LedgerEntry>,
        _limit: u32,
    ) -> Result<Vec<LedgerEntry>, StoreError> {
        Ok(Vec::new())
    }

    async fn sweep_erasures(&self, _cutoff: OffsetDateTime) -> Result<u64, StoreError> {
        Ok(0)
    }

    async fn extend_deadline(
        &self,
        _job: JobId,
        _until: OffsetDateTime,
        _reason: &ExtensionReason,
        _now: OffsetDateTime,
    ) -> Result<ExtendOutcome, StoreError> {
        Ok(ExtendOutcome::NotFound)
    }

    async fn due_jobs(
        &self,
        _before: OffsetDateTime,
        _limit: u32,
    ) -> Result<Vec<JobRecord>, StoreError> {
        Ok(Vec::new())
    }
}

#[derive(Clone, Copy)]
enum Behaviour {
    Rows(u64),
    Panic,
    Pending,
    /// Blocks its thread, as a synchronous driver call would.
    Block(Duration),
    Permanent,
    /// Never returns, and notes when the context's cancellation fires.
    AwaitCancel,
    /// Not ready yet; asks to be retried after the duration.
    NotReady(Duration),
    /// A transient failure with a retry hint.
    RetryAfter(Duration),
}

struct TestSection {
    behaviour: Behaviour,
    erase_policy: ErasePolicy,
    active: AtomicUsize,
    peak: AtomicUsize,
    /// Extract calls started, never decremented: evidence that a stopped section ran at all.
    started: Arc<AtomicUsize>,
    /// When the last extract call ended, finished or dropped.
    stopped_at: Mutex<Option<Instant>>,
    /// What the last extract call was told: job, attempt and `as_of`.
    seen: Mutex<Option<(JobId, u32, OffsetDateTime)>>,
    /// Set once an extract call's cancellation fired.
    cancelled: Arc<AtomicBool>,
    timeout: Option<Duration>,
    /// The estimated costs of the partitions `plan` returns.
    costs: Vec<u64>,
    /// The class `task_class` answers with, for tasks costing more than `class_above`.
    class: Option<TaskClass>,
    class_above: u64,
    /// The namespace `namespace` answers with.
    namespace: Option<Namespace>,
    /// The identifiers plan and extract calls were given, in call order.
    identifiers: Mutex<Vec<Option<String>>>,
}

impl TestSection {
    /// Keyed by the subject's email address.
    fn by_email(behaviour: Behaviour) -> Arc<Self> {
        let mut section = Arc::into_inner(Self::new(behaviour)).expect("sole owner");
        section.namespace = Some(email());
        Arc::new(section)
    }

    fn saw(&self, identifier: Option<&str>) {
        self.identifiers
            .lock()
            .expect("lock")
            .push(identifier.map(str::to_owned));
    }

    fn new(behaviour: Behaviour) -> Arc<Self> {
        Self::erased_by(ErasePolicy::Explicit, behaviour)
    }

    fn erased_by(erase_policy: ErasePolicy, behaviour: Behaviour) -> Arc<Self> {
        Arc::new(Self {
            behaviour,
            erase_policy,
            active: AtomicUsize::new(0),
            peak: AtomicUsize::new(0),
            started: Arc::new(AtomicUsize::new(0)),
            stopped_at: Mutex::new(None),
            seen: Mutex::new(None),
            cancelled: Arc::new(AtomicBool::new(false)),
            timeout: None,
            costs: Vec::new(),
            class: None,
            class_above: 1,
            namespace: None,
            identifiers: Mutex::new(Vec::new()),
        })
    }

    fn timing_out(behaviour: Behaviour, timeout: Duration) -> Arc<Self> {
        let mut section = Arc::into_inner(Self::new(behaviour)).expect("sole owner");
        section.timeout = Some(timeout);
        Arc::new(section)
    }

    /// Plans one partition per cost, and puts the costlier than 1 on `class`.
    fn classed(costs: Vec<u64>, class: Option<TaskClass>) -> Arc<Self> {
        let mut section = Arc::into_inner(Self::new(Behaviour::Rows(0))).expect("sole owner");
        section.costs = costs;
        section.class = class;
        Arc::new(section)
    }
}

#[async_trait]
impl Section for TestSection {
    #[expect(
        clippy::unnecessary_literal_bound,
        reason = "the signature is the trait's"
    )]
    fn name(&self) -> &str {
        "orders"
    }

    fn describe(&self) -> SectionInfo {
        SectionInfo::new("test", "test", "test", "none")
    }

    fn export_policy(&self) -> ExportPolicy {
        ExportPolicy::Exported
    }

    fn erase_policy(&self) -> ErasePolicy {
        self.erase_policy.clone()
    }

    fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    fn task_class(&self, cost: u64) -> Option<TaskClass> {
        self.class.clone().filter(|_| cost > self.class_above)
    }

    fn namespace(&self) -> Option<Namespace> {
        self.namespace.clone()
    }

    async fn plan(&self, cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        self.saw(cx.identifier);
        Ok(self
            .costs
            .iter()
            .map(|&cost| Partition {
                bounds: serde_json::json!({}),
                cost,
            })
            .collect())
    }

    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        *self.seen.lock().expect("lock") = Some((cx.job, cx.attempt, cx.as_of));
        self.saw(cx.identifier);
        self.started.fetch_add(1, Ordering::SeqCst);
        let now = self.active.fetch_add(1, Ordering::SeqCst) + 1;
        self.peak.fetch_max(now, Ordering::SeqCst);
        // Counts the call as over even when the runtime drops it mid-way.
        let _active = Active(self);
        match self.behaviour {
            Behaviour::Rows(n) => {
                tokio::time::sleep(Duration::from_millis(30)).await;
                for k in 0..n {
                    sink.push(serde_json::json!({ "k": k })).await?;
                }
                Ok(())
            }
            Behaviour::Panic => panic!("section bug"),
            Behaviour::Pending => std::future::pending().await,
            Behaviour::Block(d) => {
                #[expect(
                    clippy::disallowed_methods,
                    reason = "stands in for a section whose driver blocks its thread"
                )]
                std::thread::sleep(d);
                Ok(())
            }
            Behaviour::Permanent => Err(SectionError::permanent("partition bounds are invalid")),
            Behaviour::NotReady(after) => Err(SectionError::not_ready("export pending", after)),
            Behaviour::RetryAfter(after) => {
                Err(SectionError::transient("rate limited").retry_after(after))
            }
            Behaviour::AwaitCancel => {
                // Detached, as work that outlives the task's abort would be.
                let (cancel, cancelled) = (cx.cancel.clone(), Arc::clone(&self.cancelled));
                tokio::spawn(async move {
                    cancel.cancelled().await;
                    cancelled.store(true, Ordering::SeqCst);
                });
                std::future::pending().await
            }
        }
    }
}

struct Active<'a>(&'a TestSection);

impl Drop for Active<'_> {
    fn drop(&mut self) {
        *self.0.stopped_at.lock().expect("lock") = Some(Instant::now());
        self.0.active.fetch_sub(1, Ordering::SeqCst);
    }
}

fn class(name: &str) -> TaskClass {
    TaskClass::new(name).expect("valid class")
}

fn extract_task(seq: u32) -> ClaimedTask {
    ClaimedTask {
        id: TaskId::new(),
        lease: LeaseId::new(),
        job_id: JobId::new(),
        kind: JobKind::Export,
        phase: TaskPhase::Extract,
        class: class("extract.light"),
        section: Some("orders".to_owned()),
        partition: Some(Partition {
            bounds: serde_json::json!({ "seq": seq }),
            cost: 1,
        }),
        seq,
        attempts: 1,
        subject: Some(SubjectRef::new("subject-1").expect("subject")),
        identifiers: SubjectIdentifiers::new(),
        region: None,
        as_of: OffsetDateTime::now_utc(),
        options: serde_json::json!({}),
        part_key: None,
    }
}

struct Harness {
    store: Arc<FakeStore>,
    shutdown: CancellationToken,
    run: tokio::task::JoinHandle<()>,
    _root: Scratch,
}

struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn scratch() -> Scratch {
    Scratch(std::env::temp_dir().join(format!("tabula-offline-{}", uuid::Uuid::new_v4())))
}

fn start(
    store: Arc<FakeStore>,
    section: Arc<TestSection>,
    concurrency: u32,
    grace: Duration,
) -> Harness {
    start_in(scratch(), store, section, concurrency, grace)
}

fn start_in(
    root: Scratch,
    store: Arc<FakeStore>,
    section: Arc<TestSection>,
    concurrency: u32,
    grace: Duration,
) -> Harness {
    let registry = SectionRegistry::new(vec![section as Arc<dyn Section>]).expect("one section");
    start_with(root, store, registry, None, concurrency, grace)
}

fn start_with(
    root: Scratch,
    store: Arc<FakeStore>,
    registry: SectionRegistry,
    finalizer: Option<Arc<dyn Finalizer>>,
    concurrency: u32,
    grace: Duration,
) -> Harness {
    start_configured(root, store, registry, finalizer, concurrency, grace, |w| w)
}

/// As [`start_with`], with `configure` applied to the worker last.
fn start_configured(
    root: Scratch,
    store: Arc<FakeStore>,
    registry: SectionRegistry,
    finalizer: Option<Arc<dyn Finalizer>>,
    concurrency: u32,
    grace: Duration,
    configure: impl FnOnce(Worker) -> Worker,
) -> Harness {
    let blobs: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(&root.0).expect("blob root"));
    let profile = WorkerProfile {
        classes: vec![class("extract.light")],
        concurrency: NonZeroU32::new(concurrency).expect("nonzero"),
        max_task_cost: 100,
        lease: LEASE,
    };
    let config = RuntimeConfig {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        shutdown_grace: grace,
        settle_timeout: Duration::from_secs(1),
        reap_interval: Duration::from_secs(3600),
        ..RuntimeConfig::new(class("extract.light"), class("extract.heavy"), 100)
    };
    let mut worker = Worker::new(
        Arc::clone(&store) as Arc<dyn JobStore>,
        blobs,
        registry,
        profile,
        Arc::new(SystemClock),
        config,
    );
    if let Some(finalizer) = finalizer {
        worker = worker.with_finalizer(finalizer);
    }
    let key: Vec<u8> = (0..32).collect();
    let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
    let ring = AesKeyRing::from_base64("test", [("test", &key)]).expect("key ring");
    worker = configure(worker.with_part_keys(Arc::new(ring)));
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let run = tokio::spawn(async move { worker.run(token).await.expect("worker runs") });
    Harness {
        store,
        shutdown,
        run,
        _root: root,
    }
}

impl Harness {
    async fn until(&self, what: &str, done: impl Fn(&FakeStore) -> bool) {
        let waited = tokio::time::timeout(Duration::from_secs(10), async {
            while !done(&self.store) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await;
        assert!(
            waited.is_ok(),
            "timed out waiting for {what}; calls: {:?}",
            self.store.calls()
        );
    }

    async fn stop(self) -> Arc<FakeStore> {
        self.shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), self.run)
            .await
            .expect("worker stops")
            .expect("worker task");
        self.store
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_successful_extract_is_completed() {
    let task = extract_task(0);
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::Rows(3)),
        1,
        Duration::from_secs(1),
    );
    h.until("complete", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(store.calls(), vec![Call::Complete(id)]);
}

/// Pins the swallowed panic: a panicking section used to unwind inside the worker's task set,
/// so `fail` was never called and the task sat out its lease with nothing logged or counted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_panicking_section_is_reported_as_a_failure() {
    let task = extract_task(0);
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::Panic),
        1,
        Duration::from_secs(1),
    );
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Transient,
            "task panicked".to_owned()
        )]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_permanent_section_error_is_not_retried() {
    let task = extract_task(0);
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::Permanent),
        1,
        Duration::from_secs(1),
    );
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(matches!(
        store.calls().as_slice(),
        [Call::Fail(_, FailureKind::Permanent, _)]
    ));
}

/// Pins the stale writer: once the heartbeat reports the lease lost, the task must stop and
/// settle nothing, because another claim owns its outcome.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_lease_aborts_the_task_without_settling() {
    let section = TestSection::new(Behaviour::Pending);
    // The heartbeat answers `Lost` only once the section is running, so the test sees a
    // running section stopped, not one that never started.
    let h = start(
        FakeStore::beat_once_started(
            vec![extract_task(0)],
            Beat::Lost,
            Arc::clone(&section.started),
        ),
        Arc::clone(&section),
        1,
        Duration::from_millis(100),
    );
    // Set only when an extract call that started has ended; the section never returns by
    // itself, so it was stopped.
    h.until("the section to stop", |_| {
        section.stopped_at.lock().expect("lock").is_some()
    })
    .await;
    assert_eq!(section.started.load(Ordering::SeqCst), 1);
    assert_eq!(section.active.load(Ordering::SeqCst), 0);
    let store = h.stop().await;
    assert!(store.calls().is_empty(), "calls: {:?}", store.calls());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cancelled_job_aborts_the_task_without_settling() {
    let section = TestSection::new(Behaviour::Pending);
    // The heartbeat answers `Cancelled` only once the section is running, so the test sees a
    // running section stopped, not one that never started.
    let h = start(
        FakeStore::beat_once_started(
            vec![extract_task(0)],
            Beat::Cancelled,
            Arc::clone(&section.started),
        ),
        Arc::clone(&section),
        1,
        Duration::from_millis(100),
    );
    // Set only when an extract call that started has ended; the section never returns by
    // itself, so it was stopped.
    h.until("the section to stop", |_| {
        section.stopped_at.lock().expect("lock").is_some()
    })
    .await;
    assert_eq!(section.started.load(Ordering::SeqCst), 1);
    assert_eq!(section.active.load(Ordering::SeqCst), 0);
    let store = h.stop().await;
    assert!(store.calls().is_empty(), "calls: {:?}", store.calls());
}

/// Pins the leaseless runner: heartbeat errors used to be ignored, so a task kept running long
/// after its lease expired and another worker had taken it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unreachable_store_abandons_the_task_after_one_lease() {
    let section = TestSection::new(Behaviour::Pending);
    let h = start(
        FakeStore::new(vec![extract_task(0)], Beat::Unreachable),
        Arc::clone(&section),
        1,
        Duration::from_secs(5),
    );
    h.until("the section to start", |_| {
        section.active.load(Ordering::SeqCst) == 1
    })
    .await;
    h.until("the section to stop", |_| {
        section.active.load(Ordering::SeqCst) == 0
    })
    .await;
    // Abandoned at the lease deadline: not before it, and not a whole heartbeat after it.
    // Measured between the two events, not around the harness and this poll.
    let claimed = h.store.claimed_at.lock().expect("lock").expect("claimed");
    let stopped = section.stopped_at.lock().expect("lock").expect("stopped");
    let abandoned = stopped.duration_since(claimed);
    // The worker counts the lease from just before its call, a moment before the store's
    // answer is stamped.
    let slack = Duration::from_millis(10);
    assert!(
        abandoned + slack >= LEASE && abandoned < LEASE + LEASE / 3,
        "abandoned after {abandoned:?}, lease {LEASE:?}"
    );
    // One beat per interval up to the deadline; a retry that reused the expired deadline called
    // the store back to back instead.
    let beats = h.store.beats.load(Ordering::SeqCst);
    assert!(beats <= 4, "{beats} heartbeats within one lease");
    tokio::time::sleep(Duration::from_millis(200)).await;
    let beats = h.store.beats.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(400)).await;
    assert_eq!(
        h.store.beats.load(Ordering::SeqCst),
        beats,
        "the heartbeat must stop once the lease is past"
    );
    // The grace period is long, so a still-running task would hold up shutdown; it does not.
    let started = std::time::Instant::now();
    let store = h.stop().await;
    assert!(started.elapsed() < Duration::from_secs(2));
    assert!(store.calls().is_empty(), "calls: {:?}", store.calls());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn shutdown_releases_a_task_that_outlasts_the_grace_period() {
    let task = extract_task(0);
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::Pending),
        1,
        Duration::from_millis(100),
    );
    h.until("heartbeat", |s| s.beats.load(Ordering::SeqCst) >= 1)
        .await;
    let store = h.stop().await;
    assert_eq!(store.calls(), vec![Call::Release(id)]);
}

/// Pins the starved heartbeat: work and heartbeat used to share one `select!`, so a section that
/// blocked its thread stopped the heartbeat and let the lease lapse under a live task.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_blocking_section_does_not_stop_the_heartbeat() {
    let task = extract_task(0);
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::Block(LEASE * 2)),
        1,
        Duration::from_secs(1),
    );
    h.until("complete", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(
        store.beats.load(Ordering::SeqCst) >= 2,
        "the lease was not kept alive"
    );
    assert_eq!(store.calls(), vec![Call::Complete(id)]);
}

/// Pins the silent success: with no finisher configured, assemble used to report success, so an
/// export finished with nothing built or delivered.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn assemble_without_a_finisher_fails_permanently() {
    let task = ClaimedTask {
        phase: TaskPhase::Assemble,
        section: None,
        partition: None,
        ..extract_task(0)
    };
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::Rows(1)),
        1,
        Duration::from_secs(1),
    );
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(
        matches!(
            store.calls().as_slice(),
            [Call::Fail(_, FailureKind::Permanent, _)]
        ),
        "calls: {:?}",
        store.calls()
    );
}

/// Pins the leaked diagnostics: a failed parts listing used to put the store's error text, with
/// relation and column names in it, in the job error its owner reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn assemble_does_not_put_store_detail_in_the_job_error() {
    let task = ClaimedTask {
        phase: TaskPhase::Assemble,
        section: None,
        partition: None,
        ..extract_task(0)
    };
    let id = task.id;
    let h = start(
        FakeStore::failing_parts(vec![task], "column blob_key of tabula.parts is missing"),
        TestSection::new(Behaviour::Rows(1)),
        1,
        Duration::from_secs(1),
    );
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Transient,
            "could not list the job's parts".to_owned()
        )]
    );
}

/// Pins the late failure: planning used to ignore `Cascade` sections, so a missing eraser surfaced
/// in Verify, after the Erase tasks had already deleted data. A failed plan enqueues none.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn planning_an_erase_fails_when_a_cascade_section_has_no_eraser() {
    let task = ClaimedTask {
        kind: JobKind::Erase,
        phase: TaskPhase::Plan,
        section: None,
        partition: None,
        ..extract_task(0)
    };
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::erased_by(ErasePolicy::Cascade, Behaviour::Rows(1)),
        1,
        Duration::from_secs(1),
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Permanent,
            "section orders has no eraser registered".to_owned()
        )]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrency_never_exceeds_the_profile() {
    let tasks: Vec<_> = (0..8).map(extract_task).collect();
    let section = TestSection::new(Behaviour::Rows(1));
    let h = start(
        FakeStore::new(tasks, Beat::Extend),
        Arc::clone(&section),
        2,
        Duration::from_secs(1),
    );
    h.until("all complete", |s| s.calls().len() == 8).await;
    h.stop().await;
    let peak = section.peak.load(Ordering::SeqCst);
    assert!((1..=2).contains(&peak), "peak concurrency {peak}");
}

/// Pins the unbudgeted claim: the lease used to be counted from when the claim answered, so a
/// claim slower than its lease started work another worker could already have claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_that_answers_after_its_lease_does_not_run() {
    let task = extract_task(0);
    let id = task.id;
    let section = TestSection::new(Behaviour::Rows(1));
    let h = start(
        FakeStore::slow_claims(vec![task], LEASE + LEASE / 3),
        Arc::clone(&section),
        1,
        Duration::from_secs(1),
    );
    h.until("release", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(store.calls(), vec![Call::Release(id)]);
    assert_eq!(section.peak.load(Ordering::SeqCst), 0, "the section ran");
    assert_eq!(store.beats.load(Ordering::SeqCst), 0);
}

async fn put(blobs: &FsBlobStore, key: &str) {
    let body: tabula_core::ByteStream = Box::pin(futures::stream::iter([Ok(
        bytes::Bytes::from_static(b"{}\n"),
    )]));
    blobs
        .put_stream(&BlobKey::new(key).expect("key"), body)
        .await
        .expect("put");
}

async fn exists(blobs: &FsBlobStore, key: &str) -> bool {
    blobs
        .head(&BlobKey::new(key).expect("key"))
        .await
        .expect("head")
        .is_some()
}

/// Pins the leaked working files: parts no record names (a failed `complete`, a lost lease's
/// late write) used to stay under the job's prefix after it ended, because nothing swept it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_due_sweep_deletes_the_ended_jobs_parts_only() {
    let ended = JobId::new();
    let other = JobId::new();
    let root = scratch();
    let seed = FsBlobStore::new(&root.0).expect("blob root");
    let stale = format!(
        "jobs/{ended}/sections/section-orders/part-00000.{}.ndjson",
        LeaseId::new()
    );
    let kept = format!(
        "jobs/{other}/sections/section-orders/part-00000.{}.ndjson",
        LeaseId::new()
    );
    put(&seed, &stale).await;
    put(&seed, &kept).await;

    let store = FakeStore::new(Vec::new(), Beat::Extend);
    let sweep = BlobSweep {
        job: ended,
        done: 0,
    };
    store.due.lock().expect("lock").push(sweep);
    let h = start_in(
        root,
        store,
        TestSection::new(Behaviour::Rows(1)),
        1,
        Duration::from_secs(1),
    );
    h.until("the sweep to be recorded", |s| !s.swept().is_empty())
        .await;
    assert!(
        !exists(&seed, &stale).await,
        "the ended job's part survived"
    );
    assert!(exists(&seed, &kept).await, "another job's part was swept");
    let store = h.stop().await;
    assert_eq!(store.swept(), vec![sweep]);
}

/// Erases one row per call, slowly, out of a shared count.
struct Countdown {
    remaining: Arc<std::sync::atomic::AtomicU64>,
    calls: Arc<AtomicUsize>,
}

#[async_trait]
impl SectionEraser for Countdown {
    #[expect(
        clippy::unnecessary_literal_bound,
        reason = "the signature is the trait's"
    )]
    fn name(&self) -> &str {
        "orders"
    }

    async fn erase(&self, _cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        tokio::time::sleep(Duration::from_millis(40)).await;
        let taken = self
            .remaining
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        Ok(u64::from(taken.is_ok()))
    }

    async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        Ok(self.remaining.load(Ordering::SeqCst) == 0)
    }
}

fn erase_registry(eraser: Countdown) -> SectionRegistry {
    SectionRegistry::new(vec![
        TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
    ])
    .expect("one section")
    .with_erasers(vec![Arc::new(eraser) as Arc<dyn SectionEraser>])
    .expect("one eraser")
}

fn erase_task() -> ClaimedTask {
    ClaimedTask {
        kind: JobKind::Erase,
        phase: TaskPhase::Erase,
        partition: Some(Partition {
            bounds: serde_json::json!({}),
            cost: 1,
        }),
        ..extract_task(0)
    }
}

/// Pins the erase task that could not resume: a lease lost between batches must leave the next
/// claim to carry on from the rows that are left, ending in a completion, not an error.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erase_task_resumes_after_a_lost_lease() {
    let remaining = Arc::new(std::sync::atomic::AtomicU64::new(12));
    let calls = Arc::new(AtomicUsize::new(0));
    let eraser = || Countdown {
        remaining: Arc::clone(&remaining),
        calls: Arc::clone(&calls),
    };
    let task = erase_task();

    let first = start_with(
        scratch(),
        FakeStore::new(vec![task.clone()], Beat::Lost),
        erase_registry(eraser()),
        None,
        1,
        Duration::from_secs(1),
    );
    first
        .until("a batch to run", |_| calls.load(Ordering::SeqCst) > 0)
        .await;
    tokio::time::sleep(LEASE).await;
    let lost = first.stop().await;
    assert!(
        lost.calls().is_empty(),
        "a lost lease settled: {:?}",
        lost.calls()
    );
    let left = remaining.load(Ordering::SeqCst);
    assert!(
        left > 0 && left < 12,
        "the first claim erased {} rows",
        12 - left
    );

    let retry = ClaimedTask {
        lease: LeaseId::new(),
        attempts: 2,
        ..task
    };
    let id = retry.id;
    let second = start_with(
        scratch(),
        FakeStore::new(vec![retry], Beat::Extend),
        erase_registry(eraser()),
        None,
        1,
        Duration::from_secs(1),
    );
    second
        .until("the retry to settle", |s| !s.calls().is_empty())
        .await;
    let store = second.stop().await;
    assert_eq!(store.calls(), vec![Call::Complete(id)]);
    assert_eq!(remaining.load(Ordering::SeqCst), 0);
}

/// An erasure's verify calls no section: it enqueues one check per section that must be empty,
/// in the section's class. Each check passes or fails on its own section only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn verification_fans_out_one_check_per_section() {
    let remaining = Arc::new(std::sync::atomic::AtomicU64::new(1));
    let eraser = || Countdown {
        remaining: Arc::clone(&remaining),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let verify = ClaimedTask {
        phase: TaskPhase::Verify,
        section: None,
        partition: None,
        ..erase_task()
    };
    let h = start_with(
        scratch(),
        FakeStore::new(vec![verify], Beat::Extend),
        erase_registry(eraser()),
        None,
        1,
        Duration::from_secs(1),
    );
    h.until("a settled verify", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(matches!(store.calls().as_slice(), [Call::Complete(_)]));
    assert_eq!(
        *store.enqueued.lock().expect("lock"),
        vec![(TaskPhase::SectionVerify, class("extract.light"))]
    );

    let check = ClaimedTask {
        phase: TaskPhase::SectionVerify,
        partition: None,
        ..erase_task()
    };
    let id = check.id;
    let h = start_with(
        scratch(),
        FakeStore::new(vec![check.clone()], Beat::Extend),
        erase_registry(eraser()),
        None,
        1,
        Duration::from_secs(1),
    );
    h.until("a settled check", |s| !s.calls().is_empty()).await;
    assert_eq!(
        h.stop().await.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Transient,
            "section orders still holds the subject's data".to_owned()
        )]
    );

    remaining.store(0, Ordering::SeqCst);
    let h = start_with(
        scratch(),
        FakeStore::new(vec![check], Beat::Extend),
        erase_registry(eraser()),
        None,
        1,
        Duration::from_secs(1),
    );
    h.until("a settled check", |s| !s.calls().is_empty()).await;
    assert_eq!(h.stop().await.calls(), vec![Call::Complete(id)]);
}

fn finalize_task() -> ClaimedTask {
    ClaimedTask {
        kind: JobKind::Erase,
        phase: TaskPhase::Finalize,
        section: None,
        partition: None,
        ..extract_task(0)
    }
}

struct TestFinalizer {
    fail: bool,
    after: Arc<AtomicUsize>,
}

#[async_trait]
impl Finalizer for TestFinalizer {
    async fn finalize(
        &self,
        task: &ClaimedTask,
        store: &dyn JobStore,
        tx: &mut dyn StoreTx,
    ) -> Result<(), SectionError> {
        store
            .complete_finalize(tx, task.id, task.lease, OffsetDateTime::now_utc())
            .await
            .map_err(|e| SectionError::transient(e.to_string()))?;
        if self.fail {
            return Err(SectionError::transient("the host's last write failed"));
        }
        Ok(())
    }

    async fn finalized(&self, _task: &ClaimedTask) {
        self.after.fetch_add(1, Ordering::SeqCst);
    }
}

/// Pins the silent success on the erasure side: with no finalizer configured, the last phase
/// must fail, not report the subject erased with the account still there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finalize_without_a_finalizer_fails_permanently() {
    let task = finalize_task();
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::Rows(0)),
        1,
        Duration::from_secs(1),
    );
    h.until("a settled finalize", |s| !s.calls().is_empty())
        .await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Permanent,
            "no finalizer is configured to finish an erasure".to_owned()
        )]
    );
    assert_eq!(store.commits.load(Ordering::SeqCst), 0);
}

/// A finalizer error after the task was completed in the transaction must commit nothing: the
/// job's success and the host's writes stand or fall together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_finalize_commits_nothing() {
    let task = finalize_task();
    let id = task.id;
    let after = Arc::new(AtomicUsize::new(0));
    let finalizer = Arc::new(TestFinalizer {
        fail: true,
        after: Arc::clone(&after),
    });
    let h = start_with(
        scratch(),
        FakeStore::new(vec![task], Beat::Extend),
        SectionRegistry::new(vec![
            TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
        ])
        .expect("one section"),
        Some(finalizer),
        1,
        Duration::from_secs(1),
    );
    h.until("a settled finalize", |s| !s.calls().is_empty())
        .await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Transient,
            "the host's last write failed".to_owned()
        )]
    );
    assert_eq!(store.commits.load(Ordering::SeqCst), 0);
    assert_eq!(after.load(Ordering::SeqCst), 0);
}

/// A finalize settles in the transaction it commits; a second `complete` would find the task
/// done and report the lease lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalize_settles_in_its_own_transaction() {
    let after = Arc::new(AtomicUsize::new(0));
    let finalizer = Arc::new(TestFinalizer {
        fail: false,
        after: Arc::clone(&after),
    });
    let h = start_with(
        scratch(),
        FakeStore::new(vec![finalize_task()], Beat::Extend),
        SectionRegistry::new(vec![
            TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
        ])
        .expect("one section"),
        Some(finalizer),
        1,
        Duration::from_secs(1),
    );
    h.until("a committed finalize", |s| {
        s.commits.load(Ordering::SeqCst) == 1
    })
    .await;
    h.until("the after-commit hook", |_| {
        after.load(Ordering::SeqCst) == 1
    })
    .await;
    let store = h.stop().await;
    assert!(
        store.calls().is_empty(),
        "settled twice: {:?}",
        store.calls()
    );
}

/// An external finalizer: counts its calls, fails while `fail` is set.
struct Elsewhere {
    calls: Arc<AtomicUsize>,
    fail: bool,
    after: Arc<AtomicUsize>,
}

#[async_trait]
impl ExternalFinalizer for Elsewhere {
    async fn finalize(&self, _task: &ClaimedTask) -> Result<(), SectionError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if self.fail {
            return Err(SectionError::transient("the other database is down"));
        }
        Ok(())
    }

    async fn finalized(&self, _task: &ClaimedTask) {
        self.after.fetch_add(1, Ordering::SeqCst);
    }
}

fn start_external(store: Arc<FakeStore>, hook: Arc<Elsewhere>) -> Harness {
    start_configured(
        scratch(),
        store,
        SectionRegistry::new(vec![
            TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
        ])
        .expect("one section"),
        None,
        1,
        Duration::from_secs(1),
        move |w| {
            w.with_external_finalizer(hook)
                .with_erasure_ledger(ledger_key())
        },
    )
}

/// An external finalize runs the host's writes, then completes the job in a store transaction
/// of its own, and settles there.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_external_finalize_completes_the_job_after_the_host() {
    let calls = Arc::new(AtomicUsize::new(0));
    let after = Arc::new(AtomicUsize::new(0));
    let hook = Arc::new(Elsewhere {
        calls: Arc::clone(&calls),
        fail: false,
        after: Arc::clone(&after),
    });
    let h = start_external(FakeStore::new(vec![finalize_task()], Beat::Extend), hook);
    h.until("a committed finalize", |s| {
        s.commits.load(Ordering::SeqCst) == 1
    })
    .await;
    h.until("the after-commit hook", |_| {
        after.load(Ordering::SeqCst) == 1
    })
    .await;
    let store = h.stop().await;
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(
        store.calls().is_empty(),
        "settled outside the transaction: {:?}",
        store.calls()
    );
    assert_eq!(store.ledger.lock().expect("lock").len(), 1);
    assert_eq!(store.forgotten.lock().expect("lock").len(), 1);
}

/// Pins the order: when the host's writes fail, the job's success is not committed, and the
/// task fails as the host said, to be run again.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failed_external_finalize_commits_nothing() {
    let task = finalize_task();
    let id = task.id;
    let calls = Arc::new(AtomicUsize::new(0));
    let after = Arc::new(AtomicUsize::new(0));
    let hook = Arc::new(Elsewhere {
        calls: Arc::clone(&calls),
        fail: true,
        after: Arc::clone(&after),
    });
    let h = start_external(FakeStore::new(vec![task], Beat::Extend), hook);
    h.until("a settled finalize", |s| !s.calls().is_empty())
        .await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Transient,
            "the other database is down".to_owned()
        )]
    );
    assert_eq!(store.commits.load(Ordering::SeqCst), 0);
    assert!(store.ledger.lock().expect("lock").is_empty());
    assert_eq!(after.load(Ordering::SeqCst), 0);
}

/// Pins the lease during a slow settle: the heartbeat keeps renewing until the store answers,
/// so a completion that waits on the database past the lease still applies.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_lease_is_renewed_while_the_completion_is_pending() {
    let task = extract_task(0);
    let id = task.id;
    let h = start(
        FakeStore::slow_completions(vec![task], LEASE * 2),
        TestSection::new(Behaviour::Rows(1)),
        1,
        Duration::from_secs(1),
    );
    h.until("complete", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(store.calls(), vec![Call::Complete(id)]);
}

/// Pins a claim in flight when shutdown begins: the store already leased the task, so the
/// worker waits for the answer and hands the task straight back instead of stranding it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_claim_in_flight_at_shutdown_is_released() {
    let task = extract_task(0);
    let id = task.id;
    let section = TestSection::new(Behaviour::Rows(1));
    let h = start(
        FakeStore::slow_claims(vec![task], Duration::from_millis(300)),
        Arc::clone(&section),
        1,
        Duration::from_secs(1),
    );
    tokio::time::sleep(Duration::from_millis(100)).await;
    let store = h.stop().await;
    assert_eq!(store.calls(), vec![Call::Release(id)]);
    assert_eq!(section.started.load(Ordering::SeqCst), 0, "work started");
}

/// A finalizer whose after-commit hook never returns.
struct HangingHook;

#[async_trait]
impl Finalizer for HangingHook {
    async fn finalize(
        &self,
        task: &ClaimedTask,
        store: &dyn JobStore,
        tx: &mut dyn StoreTx,
    ) -> Result<(), SectionError> {
        store
            .complete_finalize(tx, task.id, task.lease, OffsetDateTime::now_utc())
            .await
            .map_err(|e| SectionError::transient(e.to_string()))?;
        Ok(())
    }

    async fn finalized(&self, _task: &ClaimedTask) {
        std::future::pending::<()>().await;
    }
}

/// Pins the after-commit hook that hangs: it is given up after the settle timeout, so the slot
/// frees and the next task runs on a worker of one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hanging_after_commit_hook_frees_its_slot() {
    let next = extract_task(1);
    let id = next.id;
    let h = start_with(
        scratch(),
        FakeStore::new(vec![finalize_task(), next], Beat::Extend),
        SectionRegistry::new(vec![
            TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
        ])
        .expect("one section"),
        Some(Arc::new(HangingHook)),
        1,
        Duration::from_secs(1),
    );
    h.until("the next task", |s| s.calls().contains(&Call::Complete(id)))
        .await;
    let store = h.stop().await;
    assert_eq!(store.commits.load(Ordering::SeqCst), 1);
}

/// Pins a committed finalize whose heartbeat reports the lease gone first: the commit cleared
/// it, so the task is done and its after-commit hook runs, rather than counting as lost. The
/// commit holds its thread past a heartbeat, so the heartbeat's answer is ready first.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_committed_finalize_is_done_even_if_the_heartbeat_reports_it_lost() {
    let after = Arc::new(AtomicUsize::new(0));
    let finalizer = Arc::new(TestFinalizer {
        fail: false,
        after: Arc::clone(&after),
    });
    let mut store =
        Arc::into_inner(FakeStore::new(vec![finalize_task()], Beat::Lost)).expect("sole owner");
    store.commit_hold = LEASE;
    let h = start_with(
        scratch(),
        Arc::new(store),
        SectionRegistry::new(vec![
            TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
        ])
        .expect("one section"),
        Some(finalizer),
        1,
        Duration::from_secs(1),
    );
    h.until("the after-commit hook", |_| {
        after.load(Ordering::SeqCst) == 1
    })
    .await;
    let store = h.stop().await;
    assert_eq!(store.commits.load(Ordering::SeqCst), 1);
    assert!(
        store.beats.load(Ordering::SeqCst) >= 1,
        "the heartbeat never ran"
    );
    assert!(store.calls().is_empty(), "calls: {:?}", store.calls());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn extract_is_told_its_job_attempt_and_as_of() {
    let task = extract_task(0);
    let expected = (task.job_id, task.attempts, task.as_of);
    let section = TestSection::new(Behaviour::Rows(1));
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        Arc::clone(&section),
        1,
        Duration::from_secs(1),
    );
    h.until("complete", |s| !s.calls().is_empty()).await;
    h.stop().await;
    assert_eq!(*section.seen.lock().expect("lock"), Some(expected));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extract_past_its_section_timeout_fails_as_transient() {
    let task = extract_task(0);
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::timing_out(Behaviour::Pending, Duration::from_millis(50)),
        1,
        Duration::from_secs(1),
    );
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(
        matches!(
            store.calls().as_slice(),
            [Call::Fail(task, FailureKind::Transient, message)]
                if *task == id && message.contains("did not finish within")
        ),
        "calls: {:?}",
        store.calls()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_lost_lease_fires_the_extract_cancellation() {
    let section = TestSection::new(Behaviour::AwaitCancel);
    let h = start(
        FakeStore::beat_once_started(
            vec![extract_task(0)],
            Beat::Lost,
            Arc::clone(&section.started),
        ),
        Arc::clone(&section),
        1,
        Duration::from_millis(100),
    );
    h.until("the cancellation", |_| {
        section.cancelled.load(Ordering::SeqCst)
    })
    .await;
    h.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_source_that_is_not_ready_is_deferred_with_its_hint() {
    let task = extract_task(0);
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::new(Behaviour::NotReady(Duration::from_secs(120))),
        1,
        Duration::from_secs(1),
    );
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::NotReady,
            "export pending".to_owned()
        )]
    );
    let hinted = store.hinted.lock().expect("lock").expect("a hint");
    assert!(
        hinted > Duration::from_secs(119) && hinted <= Duration::from_secs(120),
        "{hinted:?}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_transient_failure_passes_its_retry_hint_to_the_store() {
    let h = start(
        FakeStore::new(vec![extract_task(0)], Beat::Extend),
        TestSection::new(Behaviour::RetryAfter(Duration::from_secs(30))),
        1,
        Duration::from_secs(1),
    );
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(matches!(
        store.calls().as_slice(),
        [Call::Fail(_, FailureKind::Transient, _)]
    ));
    let hinted = store.hinted.lock().expect("lock").expect("a hint");
    assert!(hinted > Duration::from_secs(29), "{hinted:?}");
}

fn plan_task() -> ClaimedTask {
    ClaimedTask {
        phase: TaskPhase::Plan,
        section: None,
        partition: None,
        ..extract_task(0)
    }
}

fn section_plan_task() -> ClaimedTask {
    ClaimedTask {
        phase: TaskPhase::SectionPlan,
        partition: None,
        ..extract_task(0)
    }
}

/// An export's plan does not ask the sections for partitions: it enqueues one plan task per
/// section, in the class the section names for cost 1. This section classes only costlier
/// tasks, so its plan stays light.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_export_plan_fans_out_one_task_per_section() {
    let h = start(
        FakeStore::new(vec![plan_task()], Beat::Extend),
        TestSection::classed(vec![1, 500], Some(class("extract.api"))),
        1,
        Duration::from_secs(1),
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(matches!(store.calls().as_slice(), [Call::Complete(_)]));
    assert_eq!(
        *store.enqueued.lock().expect("lock"),
        vec![(TaskPhase::SectionPlan, class("extract.light"))]
    );
}

/// A section that names a class moves its tasks off the light/heavy split; one that answers
/// `None` keeps it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_section_class_overrides_the_cost_split() {
    let h = start(
        FakeStore::new(vec![section_plan_task()], Beat::Extend),
        TestSection::classed(vec![1, 500], Some(class("extract.api"))),
        1,
        Duration::from_secs(1),
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        *store.enqueued.lock().expect("lock"),
        vec![
            (TaskPhase::Extract, class("extract.light")),
            (TaskPhase::Extract, class("extract.api"))
        ]
    );

    let h = start(
        FakeStore::new(vec![section_plan_task()], Beat::Extend),
        TestSection::classed(vec![1, 500], None),
        1,
        Duration::from_secs(1),
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        *store.enqueued.lock().expect("lock"),
        vec![
            (TaskPhase::Extract, class("extract.light")),
            (TaskPhase::Extract, class("extract.heavy"))
        ]
    );
}

/// Erase tasks cost 1: a section that names a class for that cost moves them onto it, and one
/// that answers `None` leaves them on the configured class for cost 1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erase_plan_puts_each_task_on_its_section_class() {
    for (class_above, expected) in [(0, class("erase.api")), (1, class("extract.light"))] {
        let mut section =
            Arc::into_inner(TestSection::new(Behaviour::Rows(0))).expect("sole owner");
        section.class = Some(class("erase.api"));
        section.class_above = class_above;
        let eraser = Countdown {
            remaining: Arc::new(std::sync::atomic::AtomicU64::new(0)),
            calls: Arc::new(AtomicUsize::new(0)),
        };
        let registry = SectionRegistry::new(vec![Arc::new(section) as Arc<dyn Section>])
            .expect("one section")
            .with_erasers(vec![Arc::new(eraser) as Arc<dyn SectionEraser>])
            .expect("one eraser");
        let task = ClaimedTask {
            kind: JobKind::Erase,
            ..plan_task()
        };
        let h = start_with(
            scratch(),
            FakeStore::new(vec![task], Beat::Extend),
            registry,
            None,
            1,
            Duration::from_secs(1),
        );
        h.until("a settled plan", |s| !s.calls().is_empty()).await;
        let store = h.stop().await;
        assert!(
            matches!(store.calls().as_slice(), [Call::Complete(_)]),
            "{:?}",
            store.calls()
        );
        assert_eq!(
            *store.enqueued.lock().expect("lock"),
            vec![(TaskPhase::Erase, expected)]
        );
    }
}

fn email() -> Namespace {
    Namespace::new("email").expect("namespace")
}

fn with_email(task: ClaimedTask) -> ClaimedTask {
    ClaimedTask {
        identifiers: SubjectIdentifiers::new()
            .with(email(), "subject-1@example.org")
            .expect("identifiers"),
        ..task
    }
}

/// A job without the identifier an exported section keys its data by fails at its root plan,
/// permanently and before any section task is enqueued; the message names the namespace only.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_export_without_a_sections_identifier_fails_at_planning() {
    let task = plan_task();
    let id = task.id;
    let h = start(
        FakeStore::new(vec![task], Beat::Extend),
        TestSection::by_email(Behaviour::Rows(1)),
        1,
        Duration::from_secs(1),
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Permanent,
            "section orders keys its data by namespace email, and the job has no identifier in it"
                .to_owned()
        )]
    );
    assert!(store.enqueued.lock().expect("lock").is_empty());
}

/// The section's plan and extract calls get the job's identifier in its namespace.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_section_gets_the_identifier_in_its_namespace() {
    let section = TestSection::by_email(Behaviour::Rows(1));
    let h = start(
        FakeStore::new(
            vec![with_email(section_plan_task()), with_email(extract_task(0))],
            Beat::Extend,
        ),
        Arc::clone(&section),
        1,
        Duration::from_secs(1),
    );
    h.until("both settled", |s| s.calls().len() == 2).await;
    let store = h.stop().await;
    assert!(
        store
            .calls()
            .iter()
            .all(|call| matches!(call, Call::Complete(_))),
        "{:?}",
        store.calls()
    );
    assert_eq!(
        *section.identifiers.lock().expect("lock"),
        vec![
            Some("subject-1@example.org".to_owned()),
            Some("subject-1@example.org".to_owned())
        ]
    );
}

/// An erasure checks every erased section's identifier before it ends exports or enqueues
/// anything.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_erasure_without_a_sections_identifier_fails_at_planning() {
    let task = ClaimedTask {
        kind: JobKind::Erase,
        ..plan_task()
    };
    let id = task.id;
    let eraser = Countdown {
        remaining: Arc::new(std::sync::atomic::AtomicU64::new(0)),
        calls: Arc::new(AtomicUsize::new(0)),
    };
    let calls = Arc::clone(&eraser.calls);
    let registry = SectionRegistry::new(vec![
        TestSection::by_email(Behaviour::Rows(0)) as Arc<dyn Section>
    ])
    .expect("one section")
    .with_erasers(vec![Arc::new(eraser) as Arc<dyn SectionEraser>])
    .expect("one eraser");
    let h = start_with(
        scratch(),
        FakeStore::new(vec![task], Beat::Extend),
        registry,
        None,
        1,
        Duration::from_secs(1),
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(
        matches!(
            store.calls().as_slice(),
            [Call::Fail(task, FailureKind::Permanent, message)]
                if *task == id && message.contains("namespace email")
        ),
        "{:?}",
        store.calls()
    );
    assert!(store.enqueued.lock().expect("lock").is_empty());
    assert_eq!(calls.load(Ordering::SeqCst), 0);
}

/// Answers with one identifier per wanted namespace, and counts its calls.
#[derive(Default)]
struct Directory {
    calls: AtomicUsize,
    /// Namespaces it has no entry in.
    unknown: Vec<Namespace>,
    /// Fails every call with this.
    error: Option<SectionError>,
}

#[async_trait]
impl SubjectResolver for Directory {
    async fn resolve(&self, cx: &ResolveContext<'_>) -> Result<SubjectIdentifiers, SectionError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = &self.error {
            return Err(error.clone());
        }
        assert!(!cx.wanted.is_empty(), "asked for nothing");
        cx.wanted
            .iter()
            .filter(|namespace| !self.unknown.contains(namespace))
            .try_fold(SubjectIdentifiers::new(), |found, namespace| {
                found.with(
                    namespace.clone(),
                    format!("{}@example.org", cx.subject.id()),
                )
            })
            .map_err(|e| SectionError::permanent(e.to_string()))
    }
}

fn resolving(task: ClaimedTask, section: Arc<TestSection>, directory: &Arc<Directory>) -> Harness {
    let registry = SectionRegistry::new(vec![section as Arc<dyn Section>]).expect("one section");
    let resolver = Arc::clone(directory) as Arc<dyn SubjectResolver>;
    start_configured(
        scratch(),
        FakeStore::new(vec![task], Beat::Extend),
        registry,
        None,
        1,
        Duration::from_secs(1),
        move |worker| worker.with_resolver(resolver),
    )
}

/// The root plan asks the resolver for the identifier a section needs, and records it on the
/// job with the fan-out.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_missing_identifier_is_resolved_and_recorded_at_planning() {
    let directory = Arc::new(Directory::default());
    let h = resolving(
        plan_task(),
        TestSection::by_email(Behaviour::Rows(1)),
        &directory,
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(
        matches!(store.calls().as_slice(), [Call::Complete(_)]),
        "{:?}",
        store.calls()
    );
    assert_eq!(directory.calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        *store.resolved.lock().expect("lock"),
        vec![
            SubjectIdentifiers::new()
                .with(email(), "subject-1@example.org")
                .expect("identifiers")
        ]
    );
    assert_eq!(store.enqueued.lock().expect("lock").len(), 1);
}

/// A job that already holds every identifier never asks the resolver, and records nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_with_its_identifiers_does_not_ask_the_resolver() {
    let directory = Arc::new(Directory::default());
    let h = resolving(
        with_email(plan_task()),
        TestSection::by_email(Behaviour::Rows(1)),
        &directory,
    );
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(matches!(store.calls().as_slice(), [Call::Complete(_)]));
    assert_eq!(directory.calls.load(Ordering::SeqCst), 0);
    assert!(store.resolved.lock().expect("lock").is_empty());
}

/// A namespace the resolver cannot answer fails the job as if there were no resolver.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identifier_the_resolver_cannot_find_fails_the_plan() {
    let directory = Arc::new(Directory {
        unknown: vec![email()],
        ..Directory::default()
    });
    let task = plan_task();
    let id = task.id;
    let h = resolving(task, TestSection::by_email(Behaviour::Rows(1)), &directory);
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Permanent,
            "section orders keys its data by namespace email, and the job has no identifier in it"
                .to_owned()
        )]
    );
    assert!(store.enqueued.lock().expect("lock").is_empty());
}

/// A resolver's transient error is retried like a section's.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_failing_resolver_fails_the_plan_as_it_says() {
    let directory = Arc::new(Directory {
        error: Some(SectionError::transient("directory unavailable")),
        ..Directory::default()
    });
    let task = plan_task();
    let id = task.id;
    let h = resolving(task, TestSection::by_email(Behaviour::Rows(1)), &directory);
    h.until("a settled plan", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert_eq!(
        store.calls(),
        vec![Call::Fail(
            id,
            FailureKind::Transient,
            "directory unavailable".to_owned()
        )]
    );
}

fn ledger_key() -> Arc<LedgerKey> {
    Arc::new(
        LedgerKey::new(secrecy::SecretBox::new(vec![7u8; 32].into_boxed_slice())).expect("key"),
    )
}

/// With a ledger key, a finalize records the subject's digest in its own transaction, before
/// the host's finalise runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalize_records_the_erasure_in_the_ledger() {
    let task = finalize_task();
    let (job, subject) = (task.job_id, task.subject.clone().expect("subject"));
    let finalizer = Arc::new(TestFinalizer {
        fail: false,
        after: Arc::new(AtomicUsize::new(0)),
    });
    let key = ledger_key();
    let worker_key = Arc::clone(&key);
    let h = start_configured(
        scratch(),
        FakeStore::new(vec![task], Beat::Extend),
        SectionRegistry::new(vec![
            TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
        ])
        .expect("one section"),
        Some(finalizer),
        1,
        Duration::from_secs(1),
        move |worker| worker.with_erasure_ledger(worker_key),
    );
    h.until("a committed finalize", |s| {
        s.commits.load(Ordering::SeqCst) == 1
    })
    .await;
    let store = h.stop().await;
    let ledger = store.ledger.lock().expect("lock").clone();
    assert_eq!(ledger.len(), 1, "{ledger:?}");
    assert_eq!(ledger[0].job, job);
    assert_eq!(&ledger[0].tenant, subject.tenant());
    assert_eq!(ledger[0].digest, key.digest(&subject));
}

/// Without a key, nothing is recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_finalize_without_a_ledger_key_records_nothing() {
    let finalizer = Arc::new(TestFinalizer {
        fail: false,
        after: Arc::new(AtomicUsize::new(0)),
    });
    let h = start_with(
        scratch(),
        FakeStore::new(vec![finalize_task()], Beat::Extend),
        SectionRegistry::new(vec![
            TestSection::new(Behaviour::Rows(0)) as Arc<dyn Section>
        ])
        .expect("one section"),
        Some(finalizer),
        1,
        Duration::from_secs(1),
    );
    h.until("a committed finalize", |s| {
        s.commits.load(Ordering::SeqCst) == 1
    })
    .await;
    assert!(h.stop().await.ledger.lock().expect("lock").is_empty());
}

/// A job tagged with a region the placement has no stores for fails its extract permanently,
/// and nothing is written: residency refuses rather than places the part elsewhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_extract_of_an_unknown_region_fails_permanently() {
    use tabula_core::placement::Residency;
    use tabula_core::{Region, Single, StoreId};

    let root = scratch();
    let default = StoreId::default_store();
    let fs: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(&root.0).expect("blob root"));
    let residency = Residency::new()
        .region(
            Region::new("eu").expect("region"),
            Arc::new(Single(default.clone())),
        )
        .with_fallback(Arc::new(Single(default.clone())));
    let blobs = BlobStores::new([(default, fs)], Arc::new(residency)).expect("stores");
    let task = ClaimedTask {
        region: Some(Region::new("us").expect("region")),
        ..extract_task(0)
    };
    let store = FakeStore::new(vec![task], Beat::Extend);
    let profile = WorkerProfile {
        classes: vec![class("extract.light")],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 100,
        lease: LEASE,
    };
    let config = RuntimeConfig {
        poll_min: Duration::from_millis(10),
        poll_max: Duration::from_millis(50),
        reap_interval: Duration::from_secs(3600),
        ..RuntimeConfig::new(class("extract.light"), class("extract.heavy"), 100)
    };
    let section = TestSection::new(Behaviour::Rows(3));
    let registry = SectionRegistry::new(vec![section as Arc<dyn Section>]).expect("one section");
    let worker = Worker::new(
        Arc::clone(&store) as Arc<dyn JobStore>,
        blobs,
        registry,
        profile,
        Arc::new(SystemClock),
        config,
    );
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let run = tokio::spawn(async move { worker.run(token).await.expect("worker runs") });
    let h = Harness {
        store,
        shutdown,
        run,
        _root: root,
    };
    h.until("fail", |s| !s.calls().is_empty()).await;
    let store = h.stop().await;
    assert!(
        matches!(
            store.calls().as_slice(),
            [Call::Fail(_, FailureKind::Permanent, message)] if message.contains("region us")
        ),
        "{:?}",
        store.calls()
    );
}
