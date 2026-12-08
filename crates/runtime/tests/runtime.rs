//! End-to-end run of the worker runtime over Postgres and the filesystem blob store. Needs Docker.
#![cfg(feature = "integration")]

#[path = "../../store-pg/tests/support/mod.rs"]
mod support;

use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use futures::StreamExt as _;
use secrecy::SecretString;
use sha2::{Digest as _, Sha256};
use tabula_archive::{AesKeyRing, PartKey};
use tabula_blob::FsBlobStore;
use tabula_core::PlanContext;
use tabula_core::SubjectIdentifiers;
use tabula_core::{
    BlobKey, BlobStore, BlobStores, ClaimedTask, ErasePolicy, ExportPolicy, ExtractContext, JobId,
    JobKind, JobPart, JobStatus, JobStore, NewArtifact, NewJob, Partition, RowSink, Section,
    SectionError, SectionInfo, SectionRegistry, SubjectRef, TaskClass, WorkerProfile,
};
use tabula_runtime::{Finisher, RuntimeConfig, SystemClock, Worker};
use tabula_store_pg::{PgJobStore, PgStoreConfig};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

/// A section whose partitions are row counts; row `k` of partition `p` is a fixed JSON object.
struct MemSection {
    name: &'static str,
    partitions: Vec<u64>,
}

fn row(section: &str, partition: u64, k: u64) -> serde_json::Value {
    serde_json::json!({ "section": section, "partition": partition, "row": k })
}

fn ndjson(section: &str, partition: u64, rows: u64) -> Vec<u8> {
    let mut out = Vec::new();
    for k in 0..rows {
        out.extend(serde_json::to_vec(&row(section, partition, k)).expect("serialise"));
        out.push(b'\n');
    }
    out
}

#[async_trait]
impl Section for MemSection {
    fn name(&self) -> &str {
        self.name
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
        Ok(self
            .partitions
            .iter()
            .enumerate()
            .map(|(p, rows)| Partition {
                bounds: serde_json::json!({ "p": p }),
                cost: *rows,
            })
            .collect())
    }

    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        let p = cx.partition.bounds["p"].as_u64().expect("partition index");
        for k in 0..cx.partition.cost {
            sink.push(row(self.name, p, k)).await?;
        }
        Ok(())
    }
}

/// A ring over one test key; the key is not a placeholder, so the ring accepts it.
fn key_ring() -> Arc<AesKeyRing> {
    let key: Vec<u8> = (0..32).collect();
    let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
    Arc::new(AesKeyRing::from_base64("test", [("test", &key)]).expect("ring"))
}

/// Keeps what the parts hold when the assembly runs, and writes no volume.
struct ReadingFinisher {
    keys: Arc<AesKeyRing>,
    parts: Mutex<Vec<(JobPart, Vec<u8>)>>,
    /// The jobs whose delivery ran, each with a signal: success only queues the delivery.
    delivered: Mutex<Vec<JobId>>,
    delivery: tokio::sync::Notify,
}

#[async_trait]
impl Finisher for ReadingFinisher {
    async fn assemble(
        &self,
        task: &ClaimedTask,
        parts: &[JobPart],
        blobs: &BlobStores,
    ) -> Result<Vec<NewArtifact>, SectionError> {
        let wrapped = task.part_key.as_ref().expect("the plan sealed the parts");
        let part_key = PartKey::unwrap(self.keys.as_ref(), task.job_id, wrapped).expect("unwrap");
        let mut read = Vec::new();
        for part in parts {
            let key = BlobKey::new(part.record.blob_key.clone()).expect("key");
            let stored = blobs
                .get(&part.record.store)
                .expect("recorded store")
                .get_stream(&key)
                .await
                .expect("blob exists");
            let mut stream = part_key.open(key.as_str(), stored).expect("open");
            let mut stored = Vec::new();
            while let Some(chunk) = stream.next().await {
                stored.extend_from_slice(&chunk.expect("chunk"));
            }
            read.push((part.clone(), stored));
        }
        *self.parts.lock().expect("lock") = read;
        Ok(Vec::new())
    }

    async fn deliver(&self, task: &ClaimedTask) -> Result<(), SectionError> {
        self.delivered.lock().expect("lock").push(task.job_id);
        self.delivery.notify_waiters();
        Ok(())
    }
}

impl ReadingFinisher {
    fn new(keys: Arc<AesKeyRing>) -> Self {
        Self {
            keys,
            parts: Mutex::default(),
            delivered: Mutex::default(),
            delivery: tokio::sync::Notify::new(),
        }
    }

    /// Waits until `job`'s delivery has run.
    async fn delivered(&self, job: JobId) {
        loop {
            let signal = self.delivery.notified();
            if self.delivered.lock().expect("lock").contains(&job) {
                return;
            }
            signal.await;
        }
    }
}

fn class(name: &str) -> TaskClass {
    TaskClass::new(name).expect("valid class")
}

fn hex(bytes: &[u8]) -> String {
    let mut out = String::new();
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

fn sections() -> Vec<MemSection> {
    vec![
        MemSection {
            name: "orders",
            partitions: vec![3, 3, 3, 200],
        },
        MemSection {
            name: "profile",
            partitions: vec![1],
        },
        MemSection {
            name: "messages",
            partitions: vec![10, 150, 10, 10, 300],
        },
    ]
}

/// A small worker that also runs the control phases, and a large one for heavy extracts.
fn profiles() -> [WorkerProfile; 2] {
    let small = WorkerProfile {
        classes: vec![class("control"), class("extract.light")],
        concurrency: NonZeroU32::new(2).expect("nonzero"),
        max_task_cost: 100,
        lease: Duration::from_secs(3),
    };
    let large = WorkerProfile {
        classes: vec![class("extract.heavy"), class("extract.light")],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 10_000,
        lease: Duration::from_secs(3),
    };
    [small, large]
}

async fn create_export(store: &dyn JobStore) -> JobId {
    let job = JobId::new();
    store
        .create_job(
            NewJob {
                id: job,
                kind: JobKind::Export,
                subject: Some(SubjectRef::new("subject-7").expect("subject")),
                identifiers: SubjectIdentifiers::new(),
                region: None,
                external_ref: "request-7".to_owned(),
                priority: 0,
                deadline: None,
                as_of: OffsetDateTime::now_utc(),
                options: serde_json::json!({}),
                max_attempts: 3,
                singleton_class: class("control"),
            },
            OffsetDateTime::now_utc(),
        )
        .await
        .expect("create job");
    job
}

/// A key is `<part>.<lease>.ndjson`: fixed per partition, plus the claim that wrote it.
fn part_of(key: &str) -> String {
    let (base, lease) = key
        .strip_suffix(".ndjson")
        .and_then(|stem| stem.rsplit_once('.'))
        .expect("key has a lease and an extension");
    uuid::Uuid::parse_str(lease).expect("the lease segment is a uuid");
    base.to_owned()
}

fn registry() -> SectionRegistry {
    SectionRegistry::new(
        sections()
            .into_iter()
            .map(|s| Arc::new(s) as Arc<dyn Section>)
            .collect(),
    )
    .expect("distinct names")
}

#[tokio::test]
async fn two_differently_sized_workers_complete_an_export() {
    let pool = support::fresh_pool().await;
    let store: Arc<dyn JobStore> = Arc::new(PgJobStore::new(
        pool,
        PgStoreConfig {
            max_in_flight_per_job: NonZeroU32::new(3).expect("nonzero"),
            ..PgStoreConfig::default()
        },
    ));
    let root = std::env::temp_dir().join(format!("tabula-runtime-test-{}", uuid::Uuid::new_v4()));
    let blobs: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(&root).expect("blob root"));
    let registry = registry();
    let config = RuntimeConfig {
        poll_max: Duration::from_millis(250),
        ..RuntimeConfig::new(class("extract.light"), class("extract.heavy"), 100)
    };

    let job = create_export(store.as_ref()).await;
    let finisher = Arc::new(ReadingFinisher::new(key_ring()));

    let shutdown = CancellationToken::new();
    let mut runners = Vec::new();
    for profile in profiles() {
        let worker = Worker::new(
            Arc::clone(&store),
            Arc::clone(&blobs),
            registry.clone(),
            profile,
            Arc::new(SystemClock),
            config.clone(),
        )
        .with_finisher(Arc::clone(&finisher) as Arc<dyn Finisher>)
        .with_part_keys(finisher.keys.clone());
        runners.push(tokio::spawn(worker.run(shutdown.clone())));
    }

    let outcome = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let record = store.job(job).await.expect("read job").expect("job exists");
            if record.status.is_terminal() {
                return record;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("job finishes within a minute");
    // The job succeeds when the assembly commits and queues the delivery; the delivery itself
    // must still run, for this job, before the workers stop.
    if outcome.status == JobStatus::Succeeded {
        tokio::time::timeout(Duration::from_secs(30), finisher.delivered(job))
            .await
            .expect("the delivery ran");
    }
    shutdown.cancel();
    for runner in runners {
        runner.await.expect("worker task").expect("worker run");
    }
    assert_eq!(
        outcome.status,
        JobStatus::Succeeded,
        "error: {:?}",
        outcome.error
    );

    let mut expected = BTreeMap::new();
    for section in sections() {
        for (p, rows) in section.partitions.iter().enumerate() {
            let key = format!("jobs/{job}/sections/section-{}/part-{p:05}", section.name);
            let p = u64::try_from(p).expect("small");
            expected.insert(key, (ndjson(section.name, p, *rows), *rows));
        }
    }
    let parts = finisher.parts.lock().expect("lock").clone();
    assert_eq!(
        parts
            .iter()
            .map(|(p, _)| part_of(&p.record.blob_key))
            .collect::<Vec<_>>(),
        expected.keys().cloned().collect::<Vec<_>>(),
        "every partition has exactly one part, under its partition's key"
    );
    for (JobPart { record: part, .. }, stored) in &parts {
        let (bytes, rows) = &expected[&part_of(&part.blob_key)];
        assert_eq!(
            part.sha256,
            hex(Sha256::digest(bytes).as_ref()),
            "{}",
            part.blob_key
        );
        assert_eq!(part.rows, *rows);
        assert_eq!(part.bytes, u64::try_from(bytes.len()).expect("small"));

        assert_eq!(stored, bytes, "{}", part.blob_key);
        let key = BlobKey::new(part.blob_key.clone()).expect("key");
        let left = blobs.head(&key).await.expect("head");
        assert_eq!(
            left, None,
            "a part outlived its assembly: {}",
            part.blob_key
        );
    }
    let _ = std::fs::remove_dir_all(&root);
}
