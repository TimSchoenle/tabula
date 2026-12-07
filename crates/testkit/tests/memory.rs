//! The worker runs an export and an erasure end to end over the in-memory stores, and the
//! stores keep the contract details a host relies on.

use std::num::NonZeroU32;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use bytes::Bytes;
use futures::stream;
use secrecy::SecretString;
use tabula_archive::AesKeyRing;
use tabula_core::PlanContext;
use tabula_core::{
    ArtifactStore, BlobKey, BlobStore, ClaimedTask, CreateOutcome, EraseContext, ErasePolicy,
    ExportPolicy, ExtractContext, FailureKind, Heartbeat, JobId, JobKind, JobPart, JobStatus,
    JobStore, NewArtifact, NewJob, Partition, RowSink, Section, SectionEraser, SectionError,
    SectionInfo, SectionRegistry, Settle, StoreTx, SubjectRef, TaskClass, TicketHasher, VolumeRef,
    WorkerId, WorkerProfile, WrappedKey, artifact_prefix,
};
use tabula_core::{
    BlobClass, BlobStores, Clock, Location, Namespace, PlaceRequest, Placement, PurgeClaim,
    StoreId, SubjectIdentifiers, Unplaceable,
};
use tabula_runtime::{
    ExternalFinalizer, Finalizer, Finisher, PurgeAudit, RuntimeConfig, Sweeper, SweeperConfig,
    SystemClock, Worker,
};
use tabula_testkit::memory::{MemoryBlobStore, MemoryStore, MemoryStoreConfig, MemoryTx};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

const SUBJECT: &str = "subject-3f9d";

fn class(name: &str) -> TaskClass {
    TaskClass::new(name).expect("valid class")
}

fn subject() -> SubjectRef {
    SubjectRef::new(SUBJECT).expect("subject")
}

fn new_job(kind: JobKind) -> NewJob {
    NewJob {
        id: JobId::new(),
        kind,
        subject: Some(subject()),
        identifiers: SubjectIdentifiers::new(),
        region: None,
        external_ref: "request".to_owned(),
        priority: 0,
        deadline: None,
        as_of: OffsetDateTime::now_utc(),
        options: serde_json::json!({}),
        max_attempts: 3,
        singleton_class: class("control"),
    }
}

/// Rows of the subject, erased one per batch.
struct Orders {
    rows: AtomicU64,
}

#[async_trait]
impl Section for Orders {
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
        ErasePolicy::Explicit
    }

    async fn plan(&self, _cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        let rows = self.rows.load(Ordering::SeqCst);
        Ok((0..rows.div_ceil(5))
            .map(|p| Partition {
                bounds: serde_json::json!({ "from": p * 5 }),
                cost: 5,
            })
            .collect())
    }

    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        let from = cx.partition.bounds["from"].as_u64().unwrap_or(0);
        for k in from..self.rows.load(Ordering::SeqCst).min(from + 5) {
            sink.push(serde_json::json!({ "k": k })).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl SectionEraser for Orders {
    #[expect(
        clippy::unnecessary_literal_bound,
        reason = "the signature is the trait's"
    )]
    fn name(&self) -> &str {
        "orders"
    }

    async fn erase(&self, _cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        let taken = self
            .rows
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        Ok(u64::from(taken.is_ok()))
    }

    async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        Ok(self.rows.load(Ordering::SeqCst) == 0)
    }
}

/// Writes one volume per export, holding the part count, under the claim's prefix.
#[derive(Default)]
struct OneVolume {
    parts: Mutex<Vec<JobPart>>,
    delivered: AtomicBool,
}

#[async_trait]
impl Finisher for OneVolume {
    async fn assemble(
        &self,
        task: &ClaimedTask,
        parts: &[JobPart],
        blobs: &BlobStores,
    ) -> Result<Vec<NewArtifact>, SectionError> {
        *self.parts.lock().expect("lock") = parts.to_vec();
        let (store, blobs) = blobs
            .place(&PlaceRequest::new(BlobClass::Deliverable, task.job_id))
            .map_err(|e| SectionError::transient(e.to_string()))?;
        let prefix = artifact_prefix(task.job_id, task.lease).expect("prefix");
        let key = BlobKey::new(format!("{}/volume-1", prefix.as_str())).expect("key");
        let body = Bytes::from(parts.len().to_string());
        blobs
            .put_stream(&key, Box::pin(stream::iter([Ok(body)])))
            .await
            .map_err(|e| SectionError::transient(e.to_string()))?;
        Ok(vec![NewArtifact {
            id: tabula_core::ArtifactId::new(),
            volume: 1,
            store,
            blob_key: key.as_str().to_owned(),
            format: tabula_core::DeliveryFormat::Sealed,
            wrapped_key: WrappedKey {
                key_id: "test".to_owned(),
                bytes: vec![1, 2, 3],
            },
            sha256: "0".repeat(64),
            bytes: 1,
            expires_at: OffsetDateTime::now_utc() + time::Duration::days(7),
            max_downloads: 2,
        }])
    }

    async fn deliver(&self, _task: &ClaimedTask) -> Result<(), SectionError> {
        self.delivered.store(true, Ordering::SeqCst);
        Ok(())
    }
}

/// Forgets the subject and marks the host's own write, both in the store's transaction.
#[derive(Default)]
struct Forget {
    committed: Arc<AtomicBool>,
}

#[async_trait]
impl Finalizer for Forget {
    async fn finalize(
        &self,
        task: &ClaimedTask,
        store: &dyn JobStore,
        tx: &mut dyn StoreTx,
    ) -> Result<(), SectionError> {
        let fail = |e: tabula_core::StoreError| SectionError::transient(e.to_string());
        let subject = task.subject.clone().expect("an erasure has a subject");
        store.forget_subject(tx, &subject).await.map_err(fail)?;
        let committed = Arc::clone(&self.committed);
        tx.as_any()
            .downcast_mut::<MemoryTx>()
            .expect("the memory store's transaction")
            .on_commit(move || committed.store(true, Ordering::SeqCst));
        store
            .complete_finalize(tx, task.id, task.lease, OffsetDateTime::now_utc())
            .await
            .map_err(fail)?;
        Ok(())
    }
}

fn in_store(finalizer: &Arc<Forget>) -> impl FnOnce(Worker) -> Worker {
    let finalizer = Arc::clone(finalizer) as Arc<dyn Finalizer>;
    move |worker| worker.with_finalizer(finalizer)
}

/// The host's records in a database the job store cannot reach: one row per erased job, written
/// before the store's transaction. The first call writes and then fails, as a crash after the
/// write would.
#[derive(Default)]
struct Outbox {
    erased: Mutex<Vec<JobId>>,
    calls: AtomicU64,
}

#[async_trait]
impl ExternalFinalizer for Outbox {
    async fn finalize(&self, task: &ClaimedTask) -> Result<(), SectionError> {
        {
            let mut erased = self.erased.lock().expect("lock");
            if !erased.contains(&task.job_id) {
                erased.push(task.job_id);
            }
        }
        if self.calls.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(SectionError::transient("the connection dropped"));
        }
        Ok(())
    }
}

fn key_ring() -> Arc<AesKeyRing> {
    let key: Vec<u8> = (0..32).collect();
    let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
    Arc::new(AesKeyRing::from_base64("test", [("test", &key)]).expect("ring"))
}

async fn until_ended(store: &MemoryStore, job: JobId) -> JobStatus {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let record = store.job(job).await.expect("read").expect("job exists");
            if record.status.is_terminal() {
                return record.status;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the job ends")
}

fn start(
    store: &Arc<MemoryStore>,
    blobs: BlobStores,
    orders: &Arc<Orders>,
    finisher: &Arc<OneVolume>,
    finalize: impl FnOnce(Worker) -> Worker,
) -> (
    CancellationToken,
    tokio::task::JoinHandle<Result<(), tabula_runtime::WorkerError>>,
) {
    let registry = SectionRegistry::new(vec![Arc::clone(orders) as Arc<dyn Section>])
        .expect("registry")
        .with_erasers(vec![Arc::clone(orders) as Arc<dyn SectionEraser>])
        .expect("erasers");
    let profile = WorkerProfile {
        classes: vec![class("control"), class("light"), class("heavy")],
        concurrency: NonZeroU32::new(4).expect("nonzero"),
        max_task_cost: 1_000,
        lease: Duration::from_secs(5),
    };
    let config = RuntimeConfig {
        poll_max: Duration::from_millis(50),
        ..RuntimeConfig::new(class("light"), class("heavy"), 100)
    };
    let worker = Worker::new(
        Arc::clone(store) as Arc<dyn JobStore>,
        blobs,
        registry,
        profile,
        Arc::new(SystemClock),
        config,
    )
    .with_finisher(Arc::clone(finisher) as Arc<dyn Finisher>)
    .with_part_keys(key_ring());
    let worker = finalize(worker);
    let shutdown = CancellationToken::new();
    let run = tokio::spawn(worker.run(shutdown.clone()));
    (shutdown, run)
}

async fn sweeps_and_purges(store: &MemoryStore, export_id: JobId, erase_id: JobId) {
    // The erasure purged the volume on request; the sweeper deletes its blob once.
    let later = OffsetDateTime::now_utc();
    let claims = store
        .claim_purges(Duration::ZERO, Duration::from_secs(60), later, 10)
        .await
        .expect("claim purges");
    assert_eq!(
        claims.iter().map(|c| (c.job, c.reason)).collect::<Vec<_>>(),
        vec![(export_id, tabula_core::PurgeReason::Requested)]
    );
    assert_eq!(store.finish_purge(&claims[0], later).await, Ok(true));
    assert_eq!(store.finish_purge(&claims[0], later).await, Ok(false));

    // Both ended jobs are due for their first blob sweep, which one worker reserves at a time.
    let due = store
        .blob_sweeps_due(Duration::ZERO, later, 10)
        .await
        .expect("due");
    assert_eq!(
        due.iter().map(|s| (s.job, s.done)).collect::<Vec<_>>(),
        vec![(export_id, 0), (erase_id, 0)]
    );
    let hold = Duration::from_secs(60);
    assert_eq!(store.begin_blob_sweep(due[0], hold, later).await, Ok(true));
    assert_eq!(store.begin_blob_sweep(due[0], hold, later).await, Ok(false));
    store
        .record_blob_sweep(due[0], later)
        .await
        .expect("record");
    let due = store
        .blob_sweeps_due(Duration::ZERO, later, 10)
        .await
        .expect("due");
    assert_eq!(due[0].done, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_worker_runs_an_export_and_an_erasure() {
    let store = Arc::new(MemoryStore::default());
    let blobs = Arc::new(MemoryBlobStore::new());
    let orders = Arc::new(Orders {
        rows: AtomicU64::new(12),
    });
    let finisher = Arc::new(OneVolume::default());
    let finalizer = Arc::new(Forget::default());
    let stores = BlobStores::single(Arc::clone(&blobs) as Arc<dyn BlobStore>);
    let (shutdown, run) = start(&store, stores, &orders, &finisher, in_store(&finalizer));

    let export = new_job(JobKind::Export);
    let export_id = export.id;
    store
        .create_job(export, OffsetDateTime::now_utc())
        .await
        .expect("create export");
    assert_eq!(until_ended(&store, export_id).await, JobStatus::Succeeded);
    let parts = finisher.parts.lock().expect("lock").clone();
    assert_eq!(
        parts
            .iter()
            .map(|p| (p.section.as_str(), p.seq, p.record.rows))
            .collect::<Vec<_>>(),
        vec![("orders", 0, 5), ("orders", 1, 5), ("orders", 2, 2)]
    );

    // A ticket for the volume redeems once.
    let hasher = TicketHasher::default();
    let volume = VolumeRef {
        job: export_id,
        volume: 1,
        subject: &subject(),
    };
    let now = OffsetDateTime::now_utc();
    let tabula_core::Minted::Ticket(ticket) = hasher
        .mint(store.as_ref(), volume, Duration::from_secs(60), now)
        .await
        .expect("mint")
    else {
        panic!("the volume is available");
    };
    let grant = hasher
        .redeem(store.as_ref(), &ticket, now)
        .await
        .expect("redeem")
        .expect("granted");
    assert_eq!((grant.job, grant.volume), (export_id, 1));
    assert_eq!(
        hasher.redeem(store.as_ref(), &ticket, now).await,
        Ok(None),
        "a ticket redeems once"
    );

    let erase = new_job(JobKind::Erase);
    let erase_id = erase.id;
    assert_eq!(
        store
            .create_job_unless_active(erase, OffsetDateTime::now_utc())
            .await,
        Ok(CreateOutcome::Created)
    );
    assert_eq!(until_ended(&store, erase_id).await, JobStatus::Succeeded);
    shutdown.cancel();
    run.await.expect("worker task").expect("worker run");

    assert_eq!(orders.rows.load(Ordering::SeqCst), 0);
    assert!(finalizer.committed.load(Ordering::SeqCst));
    assert!(finisher.delivered.load(Ordering::SeqCst));
    // The erasure ended the export: its volume can no longer be ticketed, and its subject is
    // forgotten.
    let minted = hasher
        .mint(store.as_ref(), volume, Duration::from_secs(60), now)
        .await
        .expect("mint");
    assert!(
        matches!(minted, tabula_core::Minted::NotFound),
        "{minted:?}"
    );
    assert_eq!(
        store.active_job(JobKind::Export, &subject()).await,
        Ok(None)
    );

    sweeps_and_purges(&store, export_id, erase_id).await;
}

/// An erasure whose host data lives elsewhere: the host's write runs first, a failure after it
/// runs the task again, and the job succeeds once with the host's record written once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_external_finalize_is_retried_until_the_host_reports_done() {
    let store = Arc::new(MemoryStore::new(MemoryStoreConfig {
        retry_base: Duration::from_millis(10),
        retry_max: Duration::from_millis(50),
        ..MemoryStoreConfig::default()
    }));
    let blobs = Arc::new(MemoryBlobStore::new());
    let orders = Arc::new(Orders {
        rows: AtomicU64::new(7),
    });
    let finisher = Arc::new(OneVolume::default());
    let outbox = Arc::new(Outbox::default());
    let hook = Arc::clone(&outbox) as Arc<dyn ExternalFinalizer>;
    let stores = BlobStores::single(Arc::clone(&blobs) as Arc<dyn BlobStore>);
    let (shutdown, run) = start(&store, stores, &orders, &finisher, move |worker| {
        worker.with_external_finalizer(hook)
    });

    let erase = new_job(JobKind::Erase);
    let erase_id = erase.id;
    store
        .create_job(erase, OffsetDateTime::now_utc())
        .await
        .expect("create erasure");
    assert_eq!(until_ended(&store, erase_id).await, JobStatus::Succeeded);
    shutdown.cancel();
    run.await.expect("worker task").expect("worker run");

    assert_eq!(orders.rows.load(Ordering::SeqCst), 0);
    assert_eq!(
        outbox.calls.load(Ordering::SeqCst),
        2,
        "one failure, one retry"
    );
    assert_eq!(*outbox.erased.lock().expect("lock"), vec![erase_id]);
    let record = store.job(erase_id).await.expect("read").expect("job");
    assert_eq!(record.error, None);
}

/// Parts on fast working storage, deliverables in a bucket.
#[derive(Debug)]
struct Tiered;

impl Placement for Tiered {
    fn place(&self, request: &PlaceRequest<'_>) -> Result<Location, Unplaceable> {
        let id = if request.class == BlobClass::Deliverable {
            "bucket"
        } else {
            "fast"
        };
        Ok(Location::new(StoreId::new(id).expect("id")))
    }
}

struct Later(OffsetDateTime);

impl Clock for Later {
    fn now(&self) -> OffsetDateTime {
        self.0
    }
}

struct NoAudit;

#[async_trait]
impl PurgeAudit for NoAudit {
    async fn purged(&self, _purge: &PurgeClaim) {}
}

/// Pins placement end to end: parts are written to and recorded in the store the policy picks
/// for parts, the volume in the one it picks for deliverables, the parts are removed from their
/// store once the volume is recorded, and the sweeper purges the volume from its store.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn parts_and_volumes_live_in_their_placed_stores() {
    let store = Arc::new(MemoryStore::default());
    let fast = Arc::new(MemoryBlobStore::new());
    let bucket = Arc::new(MemoryBlobStore::new());
    let stores = BlobStores::new(
        [
            (
                StoreId::new("bucket").expect("id"),
                Arc::clone(&bucket) as Arc<dyn BlobStore>,
            ),
            (
                StoreId::new("fast").expect("id"),
                Arc::clone(&fast) as Arc<dyn BlobStore>,
            ),
        ],
        Arc::new(Tiered),
    )
    .expect("stores");
    let orders = Arc::new(Orders {
        rows: AtomicU64::new(7),
    });
    let finisher = Arc::new(OneVolume::default());
    let finalizer = Arc::new(Forget::default());
    let (shutdown, run) = start(
        &store,
        stores.clone(),
        &orders,
        &finisher,
        in_store(&finalizer),
    );
    let export = new_job(JobKind::Export);
    let export_id = export.id;
    store
        .create_job(export, OffsetDateTime::now_utc())
        .await
        .expect("create export");
    assert_eq!(until_ended(&store, export_id).await, JobStatus::Succeeded);
    shutdown.cancel();
    run.await.expect("worker task").expect("worker run");

    let parts = finisher.parts.lock().expect("lock").clone();
    assert_eq!(parts.len(), 2, "seven rows in parts of five");
    assert!(
        parts.iter().all(|p| p.record.store.as_str() == "fast"),
        "{parts:?}"
    );
    assert!(
        fast.keys().iter().all(|k| !k.contains("/sections/")),
        "assembly removes the parts from their store: {:?}",
        fast.keys()
    );
    let volumes = bucket.keys();
    assert_eq!(volumes.len(), 1, "{volumes:?}");
    assert!(volumes[0].contains("/archive/"), "{volumes:?}");

    let expired = OffsetDateTime::now_utc() + time::Duration::days(8);
    let sweeper = Sweeper::new(
        Arc::clone(&store) as Arc<dyn ArtifactStore>,
        stores,
        Arc::new(NoAudit),
        Arc::new(Later(expired)),
        SweeperConfig::new(Duration::from_secs(60), Duration::from_secs(3600)),
    );
    let report = sweeper.sweep_once().await.expect("sweep");
    assert_eq!(report.purged, 1);
    assert_eq!(bucket.keys(), Vec::<String>::new());
}

fn profile() -> WorkerProfile {
    WorkerProfile {
        classes: vec![class("control")],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 10,
        lease: Duration::from_secs(10),
    }
}

fn worker() -> WorkerId {
    WorkerId::new("w1").expect("worker id")
}

#[tokio::test]
async fn a_stale_lease_writes_nothing_and_an_expired_one_is_requeued() {
    let store = MemoryStore::default();
    let job = new_job(JobKind::Export);
    let t0 = OffsetDateTime::now_utc();
    store.create_job(job, t0).await.expect("create");
    let first = store
        .claim(&worker(), &profile(), t0)
        .await
        .expect("claim")
        .expect("the plan task");
    assert_eq!(
        store
            .reap(t0 + time::Duration::seconds(11))
            .await
            .expect("reap")
            .requeued,
        1
    );
    let second = store
        .claim(&worker(), &profile(), t0 + time::Duration::seconds(11))
        .await
        .expect("claim")
        .expect("requeued");
    assert_eq!((second.id, second.attempts), (first.id, 2));
    let later = t0 + time::Duration::seconds(12);
    assert_eq!(
        store
            .heartbeat(first.id, first.lease, Duration::from_secs(10), later)
            .await,
        Ok(Heartbeat::Lost)
    );
    assert_eq!(
        store
            .fail(
                first.id,
                first.lease,
                FailureKind::Permanent,
                "x",
                None,
                later
            )
            .await,
        Ok(Settle::LeaseLost)
    );
}

#[tokio::test]
async fn a_transient_failure_waits_out_its_hint_and_the_last_attempt_fails_the_job() {
    let store = MemoryStore::new(MemoryStoreConfig {
        retry_base: Duration::from_secs(1),
        ..MemoryStoreConfig::default()
    });
    let mut job = new_job(JobKind::Export);
    job.max_attempts = 2;
    let id = job.id;
    let t0 = OffsetDateTime::now_utc();
    store.create_job(job, t0).await.expect("create");
    let task = store
        .claim(&worker(), &profile(), t0)
        .await
        .expect("claim")
        .expect("task");
    let hint = t0 + time::Duration::seconds(30);
    store
        .fail(
            task.id,
            task.lease,
            FailureKind::Transient,
            "busy",
            Some(hint),
            t0,
        )
        .await
        .expect("fail");
    let early = t0 + time::Duration::seconds(29);
    assert_eq!(store.claim(&worker(), &profile(), early).await, Ok(None));
    let task = store
        .claim(&worker(), &profile(), hint)
        .await
        .expect("claim")
        .expect("retried");
    store
        .fail(
            task.id,
            task.lease,
            FailureKind::Transient,
            "busy",
            None,
            hint,
        )
        .await
        .expect("fail");
    let record = store.job(id).await.expect("read").expect("job");
    assert_eq!(
        (record.status, record.error.as_deref()),
        (JobStatus::Failed, Some("busy"))
    );
}

#[tokio::test]
async fn a_cancelled_export_stops_its_task_at_the_next_heartbeat() {
    let store = MemoryStore::default();
    let job = new_job(JobKind::Export);
    let id = job.id;
    let t0 = OffsetDateTime::now_utc();
    store.create_job(job, t0).await.expect("create");
    let task = store
        .claim(&worker(), &profile(), t0)
        .await
        .expect("claim")
        .expect("task");
    store.cancel_job(id, t0).await.expect("cancel");
    assert_eq!(
        store
            .heartbeat(task.id, task.lease, Duration::from_secs(10), t0)
            .await,
        Ok(Heartbeat::Cancelled)
    );
    let missing = JobId::new();
    assert_eq!(
        store.cancel_job(missing, t0).await,
        Err(tabula_core::StoreError::JobNotFound(missing))
    );
}

#[tokio::test]
async fn the_orphan_lock_admits_one_sweep_at_a_time() {
    let store = MemoryStore::default();
    let held = store.lock_orphans().await.expect("lock").expect("free");
    assert!(store.lock_orphans().await.expect("lock").is_none());
    drop(held);
    assert!(store.lock_orphans().await.expect("lock").is_some());
}

#[tokio::test]
async fn a_failed_blob_write_leaves_nothing_and_prefixes_match_whole_segments() {
    let blobs = MemoryBlobStore::new();
    let key = |k: &str| BlobKey::new(k).expect("key");
    let body = |b: &'static [u8]| -> tabula_core::ByteStream {
        Box::pin(stream::iter([Ok(Bytes::from_static(b))]))
    };
    blobs
        .put_stream(&key("jobs/a/x"), body(b"1"))
        .await
        .expect("put");
    blobs
        .put_stream(&key("jobs/ab/y"), body(b"2"))
        .await
        .expect("put");
    let failing: tabula_core::ByteStream = Box::pin(stream::iter([
        Ok(Bytes::from_static(b"3")),
        Err(std::io::Error::other("dropped")),
    ]));
    assert!(blobs.put_stream(&key("jobs/a/z"), failing).await.is_err());
    assert_eq!(blobs.keys(), vec!["jobs/a/x", "jobs/ab/y"]);
    assert_eq!(
        blobs.delete_prefix(&key("jobs/a")).await.expect("delete"),
        1
    );
    assert_eq!(blobs.keys(), vec!["jobs/ab/y"]);
}

#[tokio::test]
async fn a_claim_carries_the_jobs_identifiers() {
    let store = MemoryStore::default();
    let identifiers = SubjectIdentifiers::new()
        .with(Namespace::new("email").expect("namespace"), "a@example.org")
        .expect("identifiers");
    let mut job = new_job(JobKind::Export);
    job.identifiers = identifiers.clone();
    let t0 = OffsetDateTime::now_utc();
    store.create_job(job, t0).await.expect("create");
    let first = store
        .claim(&worker(), &profile(), t0)
        .await
        .expect("claim")
        .expect("the plan task");
    assert_eq!(first.identifiers, identifiers);
}

/// Two transactions writing the same restriction: the second to commit must not put back the
/// row the first replaced, such as a restriction an objection upgraded.
#[tokio::test]
async fn a_restriction_write_based_on_a_changed_row_is_refused() {
    use tabula_core::{NewRestriction, Purpose, RestrictionBasis, RestrictionStore};

    let store = MemoryStore::default();
    let now = OffsetDateTime::now_utc();
    let new = |basis| NewRestriction {
        subject: subject(),
        purpose: Purpose::new("recsys.profiling").expect("purpose"),
        basis,
        external_ref: None,
    };
    let mut tx = RestrictionStore::begin(&store).await.expect("begin");
    let id = store
        .restrict(tx.as_mut(), &new(RestrictionBasis::Restriction), now)
        .await
        .expect("restrict");
    RestrictionStore::commit(&store, tx).await.expect("commit");

    let mut stale = RestrictionStore::begin(&store).await.expect("begin");
    store
        .restrict(stale.as_mut(), &new(RestrictionBasis::Restriction), now)
        .await
        .expect("restrict");
    let mut objection = RestrictionStore::begin(&store).await.expect("begin");
    store
        .restrict(objection.as_mut(), &new(RestrictionBasis::Objection), now)
        .await
        .expect("restrict");
    RestrictionStore::commit(&store, objection)
        .await
        .expect("commit");

    assert!(
        RestrictionStore::commit(&store, stale).await.is_err(),
        "a write based on the row before the objection committed"
    );
    let row = store.get(id).await.expect("get").expect("restriction");
    assert_eq!(row.basis, RestrictionBasis::Objection);
}
