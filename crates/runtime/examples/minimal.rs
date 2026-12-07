//! The smallest complete host of the engine: one in-memory section, the filesystem blob store,
//! the Postgres job store, and one export job run end to end by a single worker.
//!
//! Needs a Postgres the example may create a `tabula` schema in:
//!
//! ```text
//! TABULA_DATABASE_URL=postgres://user:pass@localhost/scratch \
//! TABULA_KEK="$(openssl rand -base64 32)" \
//!   cargo run -p tabula-runtime --example minimal
//! ```
//!
//! `TABULA_KEK` wraps the per-job key that seals each extracted part at rest.
//!
//! A real host replaces three things: its sections (one per data area, reading its own tables),
//! the finisher (which turns parts into what the subject receives; `tabula-archive` seals them into
//! encrypted ZIP volumes), and the delivery inside it (telling the subject).

use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt as _;
use secrecy::SecretString;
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

/// A data area held in memory: `(subject, note)` rows, one partition per subject.
struct Notes {
    rows: Vec<(&'static str, &'static str)>,
}

#[async_trait]
impl Section for Notes {
    fn name(&self) -> &'static str {
        "notes"
    }

    /// What the subject's export says about this data: purpose, legal basis, retention,
    /// recipients.
    fn describe(&self) -> SectionInfo {
        SectionInfo::new(
            "Notes you wrote",
            "performance of a contract",
            "until you delete them",
            "none",
        )
    }

    fn export_policy(&self) -> ExportPolicy {
        ExportPolicy::Exported
    }

    fn erase_policy(&self) -> ErasePolicy {
        ErasePolicy::Explicit
    }

    /// Splits the subject's rows into partitions sized for one task each.
    async fn plan(&self, cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        let count = self
            .rows
            .iter()
            .filter(|(owner, _)| *owner == cx.subject.id())
            .count();
        Ok(vec![Partition {
            bounds: serde_json::json!({}),
            cost: u64::try_from(count).unwrap_or(u64::MAX),
        }])
    }

    /// Writes one partition's rows; the runtime turns them into an NDJSON part.
    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        for (owner, note) in &self.rows {
            if *owner == cx.subject.id() {
                sink.push(serde_json::json!({ "note": note })).await?;
            }
        }
        Ok(())
    }
}

/// Prints the parts instead of sealing them into volumes.
struct PrintingFinisher {
    /// Opens the job's part key; the same ring the worker seals with.
    keys: Arc<AesKeyRing>,
    parts: Mutex<usize>,
    /// Signalled once delivery ran: a succeeded export has only queued it.
    delivered: tokio::sync::Notify,
}

#[async_trait]
impl Finisher for PrintingFinisher {
    async fn assemble(
        &self,
        task: &ClaimedTask,
        parts: &[JobPart],
        blobs: &BlobStores,
    ) -> Result<Vec<NewArtifact>, SectionError> {
        // `None` only for a job planned before parts were sealed.
        let part_key = task
            .part_key
            .as_ref()
            .map(|wrapped| PartKey::unwrap(self.keys.as_ref(), task.job_id, wrapped))
            .transpose()
            .map_err(|e| SectionError::transient(e.to_string()))?;
        for part in parts {
            let key = BlobKey::new(part.record.blob_key.clone())
                .map_err(|e| SectionError::permanent(e.to_string()))?;
            // Each part is in the store recorded for it.
            let stored = blobs
                .get(&part.record.store)
                .map_err(|e| SectionError::transient(e.to_string()))?
                .get_stream(&key)
                .await
                .map_err(|e| SectionError::transient(e.to_string()))?;
            let mut body = match &part_key {
                Some(part_key) => part_key
                    .open(key.as_str(), stored)
                    .map_err(|e| SectionError::permanent(e.to_string()))?,
                None => stored,
            };
            let mut text = Vec::new();
            while let Some(chunk) = body.next().await {
                text.extend_from_slice(&chunk.map_err(|e| SectionError::transient(e.to_string()))?);
            }
            println!(
                "job {}: part {} holds {} rows:\n{}",
                task.job_id,
                part.record.blob_key,
                part.record.rows,
                String::from_utf8_lossy(&text)
            );
        }
        if let Ok(mut count) = self.parts.lock() {
            *count += parts.len();
        }
        Ok(Vec::new())
    }

    async fn deliver(&self, task: &ClaimedTask) -> Result<(), SectionError> {
        println!("job {}: tell the subject it is ready", task.job_id);
        // `notify_one` keeps the signal if `main` is not waiting yet.
        self.delivered.notify_one();
        Ok(())
    }
}

fn class(name: &str) -> Result<TaskClass, Box<dyn std::error::Error>> {
    Ok(TaskClass::new(name)?)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("TABULA_DATABASE_URL")
        .map_err(|_| "set TABULA_DATABASE_URL to a Postgres the example may write to")?;
    let kek =
        SecretString::from(std::env::var("TABULA_KEK").map_err(
            |_| "set TABULA_KEK to a base64 AES-256 key, e.g. `openssl rand -base64 32`",
        )?);
    let keys = Arc::new(AesKeyRing::from_base64("minimal", [("minimal", &kek)])?);
    let pool = sqlx::PgPool::connect(&url).await?;
    // The engine's own schema and history table; a host runs this from its migration step.
    tabula_store_pg::migrate(&pool).await?;

    let store: Arc<dyn JobStore> = Arc::new(PgJobStore::new(pool, PgStoreConfig::default()));
    let root = std::env::temp_dir().join(format!("tabula-minimal-{}", uuid::Uuid::new_v4()));
    let blobs: Arc<dyn BlobStore> = Arc::new(FsBlobStore::new(&root)?);
    let registry = SectionRegistry::new(vec![Arc::new(Notes {
        rows: vec![
            ("alice", "buy milk"),
            ("bob", "call mum"),
            ("alice", "water plants"),
        ],
    }) as Arc<dyn Section>])?;

    let job = JobId::new();
    store
        .create_job(
            NewJob {
                id: job,
                kind: JobKind::Export,
                subject: Some(SubjectRef::new("alice")?),
                identifiers: SubjectIdentifiers::new(),
                region: None,
                external_ref: "request-1".to_owned(),
                priority: 0,
                deadline: None,
                as_of: OffsetDateTime::now_utc(),
                options: serde_json::json!({}),
                max_attempts: 3,
                singleton_class: class("control")?,
            },
            OffsetDateTime::now_utc(),
        )
        .await?;

    // One worker that claims every class; a larger host splits heavy extracts onto their own.
    let profile = WorkerProfile {
        classes: vec![class("control")?, class("light")?, class("heavy")?],
        concurrency: NonZeroU32::new(2).ok_or("concurrency")?,
        max_task_cost: 1_000_000,
        lease: Duration::from_secs(30),
    };
    let finisher = Arc::new(PrintingFinisher {
        keys: Arc::clone(&keys),
        parts: Mutex::default(),
        delivered: tokio::sync::Notify::new(),
    });
    let worker = Worker::new(
        Arc::clone(&store),
        Arc::clone(&blobs),
        registry,
        profile,
        Arc::new(SystemClock),
        RuntimeConfig::new(class("light")?, class("heavy")?, 10_000),
    )
    .with_finisher(Arc::clone(&finisher) as Arc<dyn Finisher>)
    .with_part_keys(keys);
    let shutdown = CancellationToken::new();
    let running = tokio::spawn(worker.run(shutdown.clone()));

    let record = loop {
        let record = store.job(job).await?.ok_or("the job vanished")?;
        if record.status.is_terminal() {
            break record;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    // The export succeeds when its volumes are recorded, in the same transaction that queues
    // the delivery; wait for that to run before stopping the worker.
    if record.status == JobStatus::Succeeded {
        tokio::time::timeout(Duration::from_secs(30), finisher.delivered.notified())
            .await
            .map_err(|_| "the delivery did not run")?;
    }
    shutdown.cancel();
    running.await??;
    let _ = std::fs::remove_dir_all(&root);
    println!("job {job} ended {:?}", record.status);
    Ok(())
}
