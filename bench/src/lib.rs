//! Fixtures shared by the criterion (`benches/wall.rs`) and gungraun (`benches/instructions.rs`)
//! benchmarks, so both measure exactly the same work.
//!
//! The key-encryption key, the rows and the clock are fixed, so instruction counts compare across
//! runs and machines. Data keys, nonces and ids stay random; they cost the same whatever their
//! value.

use std::future::Future;
use std::sync::Arc;

use base64::Engine as _;
use bytes::Bytes;
use futures::{StreamExt as _, stream};
use secrecy::{SecretBox, SecretString};
use sha2::{Digest as _, Sha256};
use tabula_archive::{
    AesKeyRing, ArchiveConfig, ArchiveJob, PartKey, SealedVolume, Terms, assemble,
};
use tabula_core::PlanContext;
use tabula_core::{
    BlobKey, BlobStore, BlobStores, ByteStream, Clock, ErasePolicy, ExportPolicy, ExtractContext,
    JobId, JobPart, LeaseId, NewArtifact, PartRecord, Partition, RowSink, Section, SectionError,
    SectionInfo, SectionRegistry, StoreId, TicketHasher, TicketScheme, WrappedKey,
};
use tabula_testkit::memory::MemoryBlobStore;
use time::OffsetDateTime;

/// The fixed clock.
///
/// # Panics
/// Never: the timestamp is in range.
pub fn now() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("in range")
}

/// A [`Clock`] stopped at [`now`].
#[derive(Debug, Clone, Copy)]
pub struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> OffsetDateTime {
        now()
    }
}

/// A key ring over one fixed AES-256 key-encryption key.
///
/// # Panics
/// If the ring refuses a well-formed key.
pub fn ring() -> AesKeyRing {
    let key: Vec<u8> = (0u8..32)
        .map(|b| b.wrapping_mul(29).wrapping_add(11))
        .collect();
    let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
    AesKeyRing::from_base64("bench", [("bench", &key)]).expect("a valid ring")
}

/// About `bytes` of NDJSON rows shaped like a typical export: a few short fields and a longer
/// free-text one, so DEFLATE sees realistic redundancy.
pub fn ndjson(bytes: usize) -> Vec<u8> {
    let mut out = Vec::with_capacity(bytes + 256);
    let mut k = 0u64;
    while out.len() < bytes {
        let line = format!(
            "{{\"id\":{k},\"created_at\":\"2026-12-{:02}T{:02}:{:02}:00Z\",\"status\":\"{}\",\"amount_cents\":{},\"note\":\"order {k} for customer, delivered to the usual address, no remarks\"}}\n",
            k % 28 + 1,
            k % 24,
            k % 60,
            ["paid", "shipped", "refunded"][usize::try_from(k % 3).unwrap_or(0)],
            (k * 7919) % 100_000,
        );
        out.extend_from_slice(line.as_bytes());
        k += 1;
    }
    out.truncate(bytes);
    out
}

/// `bytes` as a stream of 64 KiB chunks, as a blob store hands them out.
pub fn chunks(bytes: &[u8]) -> ByteStream {
    let pieces: Vec<std::io::Result<Bytes>> = bytes
        .chunks(64 * 1024)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    Box::pin(stream::iter(pieces))
}

/// Drains a stream into one buffer.
///
/// # Panics
/// If the stream fails, which the fixtures never make it do.
pub async fn drain(body: ByteStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut body = body;
    while let Some(chunk) = body.next().await {
        out.extend_from_slice(&chunk.expect("the fixture stream does not fail"));
    }
    out
}

thread_local! {
    static RUNTIME: tokio::runtime::Runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a current-thread runtime");
}

/// Runs a future to completion on this thread's runtime. Assembly compresses on Tokio's
/// blocking pool, so a plain executor will not do.
///
/// The runtime is built on first use; call [`warm`] in a benchmark's setup so that cost stays
/// out of the measurement.
///
/// # Panics
/// If the runtime cannot be built.
pub fn block_on<F: Future>(future: F) -> F::Output {
    RUNTIME.with(|runtime| runtime.block_on(future))
}

/// Builds this thread's runtime, and its blocking pool, before anything is measured.
pub fn warm() {
    block_on(async {
        let _ = tokio::task::spawn_blocking(|| ()).await;
    });
}

/// The blob key a part is stored under.
pub const PART_KEY: &str = "jobs/bench/sections/section-orders/part-00000.lease.ndjson";

/// A job's part key, generated under [`ring`].
///
/// # Panics
/// If wrapping fails, which the fixed ring never does.
pub fn part_key() -> (PartKey, JobId, WrappedKey) {
    let job = JobId::new();
    let (key, wrapped) = PartKey::generate(&ring(), job).expect("a part key");
    (key, job, wrapped)
}

/// `plaintext` sealed under `key` as the part at [`PART_KEY`].
///
/// # Panics
/// If sealing fails, which it does not for an intact stream.
pub fn sealed(key: &PartKey, plaintext: &[u8]) -> Vec<u8> {
    let body = key.seal(PART_KEY, chunks(plaintext)).expect("seal");
    block_on(drain(body))
}

/// The one section an assembled export holds.
pub struct Orders;

#[async_trait::async_trait]
impl Section for Orders {
    #[expect(
        clippy::unnecessary_literal_bound,
        reason = "the signature is the trait's"
    )]
    fn name(&self) -> &str {
        "orders"
    }

    fn describe(&self) -> SectionInfo {
        SectionInfo::new("orders", "contract", "10 years", "none")
    }

    fn export_policy(&self) -> ExportPolicy {
        ExportPolicy::Exported
    }

    fn erase_policy(&self) -> ErasePolicy {
        ErasePolicy::Explicit
    }

    async fn plan(&self, _cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        Ok(Vec::new())
    }

    async fn extract(
        &self,
        _cx: &ExtractContext<'_>,
        _sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        Ok(())
    }
}

/// An export ready to assemble: sealed parts in a blob store, and what the job records of them.
pub struct Export {
    /// Holds the sealed parts, and the volumes once assembled.
    pub blobs: Arc<MemoryBlobStore>,
    /// `blobs` as the only store, for assembly.
    pub stores: BlobStores,
    /// The key-encryption keys.
    pub keys: AesKeyRing,
    /// The job.
    pub job: JobId,
    /// The claim of its assemble task.
    pub lease: LeaseId,
    /// Its parts.
    pub parts: Vec<JobPart>,
    /// The key its parts are sealed with, wrapped.
    pub part_key: WrappedKey,
    /// Its sections.
    pub registry: SectionRegistry,
}

/// `count` parts of `bytes` NDJSON each, sealed and stored.
///
/// # Panics
/// If storing a part fails, which the memory store never does.
pub fn export(count: u32, bytes: usize) -> Export {
    let blobs = Arc::new(MemoryBlobStore::new());
    let keys = ring();
    let job = JobId::new();
    let (key, part_key) = PartKey::generate(&keys, job).expect("a part key");
    let plaintext = ndjson(bytes);
    let rows = u64::try_from(
        plaintext
            .split_inclusive(|b| *b == b'\n')
            .filter(|l| l.ends_with(b"\n"))
            .count(),
    )
    .unwrap_or(0);
    let sha256 = hex(&Sha256::digest(&plaintext));
    let mut parts = Vec::new();
    for seq in 0..count {
        let blob_key = format!("jobs/{job}/sections/section-orders/part-{seq:05}.lease.ndjson");
        let sealed = key.seal(&blob_key, chunks(&plaintext)).expect("seal");
        let stored_at = BlobKey::new(blob_key.clone()).expect("key");
        block_on(blobs.put_stream(&stored_at, sealed)).expect("store a part");
        parts.push(JobPart {
            section: "orders".to_owned(),
            seq,
            record: PartRecord {
                store: StoreId::default_store(),
                blob_key,
                sha256: sha256.clone(),
                rows,
                bytes: u64::try_from(plaintext.len()).unwrap_or(u64::MAX),
            },
        });
    }
    Export {
        stores: BlobStores::single(Arc::clone(&blobs) as Arc<dyn BlobStore>),
        blobs,
        keys,
        job,
        lease: LeaseId::new(),
        parts,
        part_key,
        registry: SectionRegistry::new(vec![Arc::new(Orders) as Arc<dyn Section>])
            .expect("one section"),
    }
}

/// Assembles `export` into sealed volumes at DEFLATE `level`.
///
/// # Panics
/// If assembly fails, which it does not for a well-formed export.
pub fn assemble_export(export: &Export, level: u32) -> Vec<NewArtifact> {
    let config = ArchiveConfig::new("bench", 1 << 34, 1 << 30)
        .and_then(|c| c.with_compression_level(level))
        .expect("valid settings");
    let job = ArchiveJob {
        job: export.job,
        lease: export.lease,
        as_of: now(),
        registry: &export.registry,
        parts: &export.parts,
        part_key: Some(&export.part_key),
        region: None,
    };
    let terms = Terms {
        ttl: std::time::Duration::from_hours(7 * 24),
        max_downloads: 3,
    };
    block_on(assemble(
        &config,
        job,
        terms,
        &export.stores,
        &export.keys,
        &FixedClock,
    ))
    .expect("assemble")
}

/// What opening the first volume of an assembled export needs.
pub fn volume(artifacts: &[NewArtifact]) -> SealedVolume {
    let first = &artifacts[0];
    SealedVolume {
        artifact: first.id,
        volume: first.volume,
        blob_key: first.blob_key.clone(),
        wrapped_key: first.wrapped_key.clone(),
        bytes: first.bytes,
    }
}

fn hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    bytes.iter().fold(String::new(), |mut out, b| {
        let _ = write!(out, "{b:02x}");
        out
    })
}

/// A ticket hasher over plain SHA-256, and one over HMAC-SHA-256 under a fixed key.
///
/// # Panics
/// Never: the fixed key is long enough.
pub fn hashers() -> (TicketHasher, TicketHasher) {
    let key: Box<[u8]> = (0u8..32).collect();
    let hmac = TicketScheme::hmac(SecretBox::new(key)).expect("a 32-byte key");
    (TicketHasher::default(), TicketHasher::new(hmac, None))
}
