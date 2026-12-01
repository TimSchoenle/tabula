//! Assembles a job's parts into sealed volumes, streaming each from blob store to blob store.

use std::io;
use std::time::{Duration, Instant};

use bytes::Bytes;
use dsr_core::{
    ArtifactId, BlobError, BlobKey, BlobStore, ByteStream, Clock, JobId, JobPart, KeyProvider,
    LeaseId, NewArtifact, SectionError, SectionRegistry, artifact_prefix,
};
use futures::{StreamExt as _, stream};
use sha2::{Digest as _, Sha256};
use time::OffsetDateTime;
use tokio::sync::mpsc;

use crate::keys::generate_data_key;
use crate::manifest::{self, MANIFEST_NAME, Placed};
use crate::metrics::{ARTIFACT_BYTES, ASSEMBLE_DURATION};
use crate::plan::{self, PlannedPart};
use crate::readme::{self, README_NAME};
use crate::seal::{Sealer, context, sealed_len};
use crate::zip::{ZipOptions, ZipWriter, entry_bound};

/// Sealed chunks buffered between the archive writer and the blob store.
const CHANNEL_DEPTH: usize = 4;
/// Archive bytes collected before they are sealed and sent.
const FLUSH_BYTES: usize = 64 * 1024;
/// Smallest volume cap, in largest parts.
const MIN_PARTS_PER_VOLUME: u64 = 4;

/// Settings of every archive a host writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveConfig {
    prefix: String,
    volume_max_bytes: u64,
}

/// Error returned for archive settings that cannot work.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidArchiveConfig {
    /// The file name prefix is not a plain lowercase name.
    #[error("archive prefix {0:?} must be 1 to 32 of [a-z0-9-]")]
    Prefix(String),
    /// A volume could not hold a few parts of the largest size.
    #[error("a volume cap of {cap} bytes is below {minimum}, four parts of the largest size")]
    VolumeCap {
        /// The rejected cap.
        cap: u64,
        /// The smallest accepted cap.
        minimum: u64,
    },
}

impl ArchiveConfig {
    /// Checks the settings. `part_max_bytes` is the size the host caps its parts at.
    ///
    /// # Errors
    /// [`InvalidArchiveConfig`] for a prefix that is not `[a-z0-9-]` or a cap below four parts.
    pub fn new(
        prefix: &str,
        volume_max_bytes: u64,
        part_max_bytes: u64,
    ) -> Result<Self, InvalidArchiveConfig> {
        let valid = (1..=32).contains(&prefix.len())
            && prefix
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-');
        if !valid {
            return Err(InvalidArchiveConfig::Prefix(prefix.to_owned()));
        }
        let minimum = part_max_bytes.saturating_mul(MIN_PARTS_PER_VOLUME);
        if volume_max_bytes < minimum {
            return Err(InvalidArchiveConfig::VolumeCap {
                cap: volume_max_bytes,
                minimum,
            });
        }
        Ok(Self {
            prefix: prefix.to_owned(),
            volume_max_bytes,
        })
    }
}

/// The name a volume is downloaded under.
#[must_use]
pub fn volume_file_name(prefix: &str, job: JobId, volume: u32) -> String {
    format!("{prefix}-export-{job}-{volume:03}.zip")
}

fn blob_key(key: String) -> Result<BlobKey, ArchiveError> {
    BlobKey::new(key).map_err(|e| ArchiveError::Blob(e.into()))
}

/// Failure to assemble an archive. Holds no subject data.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ArchiveError {
    /// A part belongs to a section whose name cannot form an entry path.
    #[error("section name {0:?} cannot form an archive path")]
    SectionName(String),
    /// The volume numbers ran out.
    #[error("the export needs too many volumes")]
    TooManyVolumes,
    /// A part is gone from the blob store.
    #[error("a part of the export is missing")]
    MissingPart,
    /// A part is not the one its record describes.
    #[error("a part of the export does not match its record")]
    PartMismatch,
    /// The blob store failed.
    #[error("archive blob I/O failed: {0}")]
    Blob(BlobError),
    /// The archive could not be written.
    #[error("archive write failed: {0}")]
    Write(#[from] io::Error),
    /// The data key could not be generated or wrapped.
    #[error("the volume's key could not be wrapped")]
    Key,
    /// The manifest could not be rendered.
    #[error("the manifest could not be rendered")]
    Manifest,
    /// The blob store stopped reading the volume; its own error says why.
    #[error("the blob writer stopped")]
    WriterStopped,
}

impl From<ArchiveError> for SectionError {
    fn from(err: ArchiveError) -> Self {
        match err {
            ArchiveError::SectionName(_)
            | ArchiveError::TooManyVolumes
            | ArchiveError::MissingPart
            | ArchiveError::Manifest => Self::permanent(err.to_string()),
            ArchiveError::Blob(_) | ArchiveError::Write(_) => {
                tracing::warn!(error = %err, "dsr archive I/O failed");
                Self::transient("the archive could not be written")
            }
            _ => Self::transient(err.to_string()),
        }
    }
}

/// The export to assemble.
#[derive(Clone, Copy)]
pub struct ArchiveJob<'a> {
    /// The job.
    pub job: JobId,
    /// The claim of its assemble task.
    pub lease: LeaseId,
    /// Dates every archive entry.
    pub as_of: OffsetDateTime,
    /// Every section, exported or not, for the manifest and README.
    pub registry: &'a SectionRegistry,
    /// The job's parts, by section and position.
    pub parts: &'a [JobPart],
}

/// How long and how often the volumes can be downloaded.
#[derive(Clone, Copy, Debug)]
pub struct Terms {
    /// Time from the end of the assembly until the volumes expire.
    pub ttl: Duration,
    /// Downloads each volume allows.
    pub max_downloads: u32,
}

/// Writes the job's volumes and returns what to record about them.
///
/// Neither an archive nor a part is held in memory or written to local disk.
///
/// # Errors
/// [`ArchiveError`] when a part is missing or altered, or when storage fails. Volumes already
/// written stay under [`artifact_prefix`] for the caller to delete.
pub async fn assemble(
    config: &ArchiveConfig,
    job: ArchiveJob<'_>,
    terms: Terms,
    blobs: &dyn BlobStore,
    keys: &dyn KeyProvider,
    clock: &dyn Clock,
) -> Result<Vec<NewArtifact>, ArchiveError> {
    let started = Instant::now();
    let mut planned = plan::place(job.parts)?;
    let volumes = split_to_fit(config, job, &mut planned)?;
    let manifest = render_manifest(config, job, volumes, &planned)?;
    let readme = readme::render(job.job, job.as_of, job.registry, volumes);
    let mut written = Vec::new();
    for volume in 1..=volumes {
        let contents = Contents {
            manifest: &manifest,
            readme: &readme,
            parts: planned.iter().filter(|p| p.volume == volume).collect(),
        };
        written.push(write_volume(job, volume, &contents, blobs, keys).await?);
    }
    // Dated from the end, so a long assembly does not eat into the time to download it.
    let expires_at = time::Duration::try_from(terms.ttl)
        .ok()
        .and_then(|ttl| clock.now().checked_add(ttl))
        .ok_or_else(|| io::Error::other("the artifact lifetime is too long to represent"))?;
    ::metrics::histogram!(ASSEMBLE_DURATION).record(started.elapsed().as_secs_f64());
    Ok(written
        .into_iter()
        .map(|volume| volume.into_artifact(expires_at, terms.max_downloads))
        .collect())
}

/// Plans the volumes. The manifest's size depends on the plan, so it is bounded first, by the
/// manifest of a plan with one volume per part.
fn split_to_fit(
    config: &ArchiveConfig,
    job: ArchiveJob<'_>,
    planned: &mut [PlannedPart<'_>],
) -> Result<u32, ArchiveError> {
    for (number, part) in (1u32..).zip(planned.iter_mut()) {
        part.volume = number;
    }
    let most = u32::try_from(planned.len())
        .map_err(|_| ArchiveError::TooManyVolumes)?
        .max(1);
    let manifest = render_manifest(config, job, most, planned)?;
    let readme = readme::render(job.job, job.as_of, job.registry, most);
    let overhead = entry_bound(MANIFEST_NAME, len(&manifest))
        .saturating_add(entry_bound(README_NAME, len(readme.as_bytes())));
    plan::split(planned, config.volume_max_bytes, overhead)
}

fn len(bytes: &[u8]) -> u64 {
    u64::try_from(bytes.len()).unwrap_or(u64::MAX)
}

fn render_manifest(
    config: &ArchiveConfig,
    job: ArchiveJob<'_>,
    volumes: u32,
    planned: &[PlannedPart<'_>],
) -> Result<Vec<u8>, ArchiveError> {
    let placed: Vec<Placed<'_>> = planned
        .iter()
        .map(|p| Placed {
            section: &p.part.section,
            path: &p.path,
            volume: p.volume,
            rows: p.part.record.rows,
            bytes: p.part.record.bytes,
            sha256: &p.part.record.sha256,
        })
        .collect();
    manifest::render(
        job.job,
        job.as_of,
        job.registry,
        volumes,
        |number| volume_file_name(&config.prefix, job.job, number),
        &placed,
    )
    .map_err(|_| ArchiveError::Manifest)
}

/// What goes into one volume.
struct Contents<'a> {
    manifest: &'a [u8],
    readme: &'a str,
    parts: Vec<&'a PlannedPart<'a>>,
}

struct Written {
    id: ArtifactId,
    volume: u32,
    blob_key: String,
    wrapped_key: dsr_core::WrappedKey,
    sha256: String,
    bytes: u64,
}

impl Written {
    fn into_artifact(self, expires_at: OffsetDateTime, max_downloads: u32) -> NewArtifact {
        NewArtifact {
            id: self.id,
            volume: self.volume,
            blob_key: self.blob_key,
            wrapped_key: self.wrapped_key,
            sha256: self.sha256,
            bytes: self.bytes,
            expires_at,
            max_downloads,
        }
    }
}

async fn write_volume(
    job: ArchiveJob<'_>,
    volume: u32,
    contents: &Contents<'_>,
    blobs: &dyn BlobStore,
    keys: &dyn KeyProvider,
) -> Result<Written, ArchiveError> {
    let id = ArtifactId::new();
    let data_key = generate_data_key();
    let wrapped_key = keys
        .wrap(&data_key, &context(id, volume))
        .map_err(|_| ArchiveError::Key)?;
    let sealer = Sealer::new(&data_key, id, volume).map_err(|_| ArchiveError::Key)?;
    let prefix = artifact_prefix(job.job, job.lease).map_err(|e| ArchiveError::Blob(e.into()))?;
    let key = blob_key(format!("{prefix}/volume-{volume:03}.zip.enc"))?;

    let (tx, rx) = mpsc::channel(CHANNEL_DEPTH);
    let body: ByteStream = Box::pin(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }));
    let produce = async {
        let mut sink = VolumeSink {
            tx,
            sealer,
            sha256: Sha256::new(),
            bytes: 0,
        };
        let result = write_contents(job.as_of, contents, blobs, &mut sink).await;
        match result {
            Ok(()) => sink.finish().await,
            Err(err) => {
                // Fails the write, so the blob store discards the partial volume.
                let failed = io::Error::other("the archive could not be produced");
                let _ = sink.tx.send(Err(failed)).await;
                Err(err)
            }
        }
    };
    // A failed write drops the body, which ends `produce` at its next send.
    let (produced, stored) = tokio::join!(produce, blobs.put_stream(&key, body));
    let (sha256, bytes) = match (produced, stored) {
        (Err(ArchiveError::WriterStopped) | Ok(_), Err(err)) => {
            return Err(ArchiveError::Blob(err));
        }
        (Err(err), _) => return Err(err),
        (Ok((sha256, bytes)), Ok(meta)) => {
            if meta.bytes != sealed_len(bytes) {
                return Err(io::Error::other("the stored volume has the wrong size").into());
            }
            (sha256, bytes)
        }
    };
    #[expect(
        clippy::cast_precision_loss,
        reason = "a histogram sample; volumes are far below 2^53 bytes"
    )]
    ::metrics::histogram!(ARTIFACT_BYTES).record(bytes as f64);
    Ok(Written {
        id,
        volume,
        blob_key: key.into(),
        wrapped_key,
        sha256,
        bytes,
    })
}

/// Hashes and seals archive bytes on their way to the blob store.
struct VolumeSink {
    tx: mpsc::Sender<io::Result<Bytes>>,
    sealer: Sealer,
    sha256: Sha256,
    bytes: u64,
}

impl VolumeSink {
    /// Seals and sends what `archive` holds, leaving it empty.
    async fn send(&mut self, archive: &mut Vec<u8>) -> Result<(), ArchiveError> {
        self.sha256.update(&archive);
        self.bytes += len(archive);
        let mut sealed = Vec::with_capacity(archive.len() + FLUSH_BYTES);
        self.sealer.push(archive, &mut sealed)?;
        archive.clear();
        self.forward(sealed).await
    }

    async fn forward(&self, sealed: Vec<u8>) -> Result<(), ArchiveError> {
        if sealed.is_empty() {
            return Ok(());
        }
        self.tx
            .send(Ok(sealed.into()))
            .await
            .map_err(|_| ArchiveError::WriterStopped)
    }

    /// Seals the last chunk and returns the plaintext's digest and size.
    async fn finish(self) -> Result<(String, u64), ArchiveError> {
        let Self {
            tx,
            sealer,
            sha256,
            bytes,
        } = self;
        let mut sealed = Vec::new();
        sealer.finish(&mut sealed)?;
        tx.send(Ok(sealed.into()))
            .await
            .map_err(|_| ArchiveError::WriterStopped)?;
        Ok((hex(sha256.finalize().as_ref()), bytes))
    }
}

async fn write_contents(
    as_of: OffsetDateTime,
    contents: &Contents<'_>,
    blobs: &dyn BlobStore,
    sink: &mut VolumeSink,
) -> Result<(), ArchiveError> {
    let mut zip = ZipWriter::new(as_of, ZipOptions::default());
    let mut out = Vec::new();
    for (name, data) in [
        (MANIFEST_NAME, contents.manifest),
        (README_NAME, contents.readme.as_bytes()),
    ] {
        zip.begin(name, len(data), &mut out)?;
        for chunk in data.chunks(FLUSH_BYTES) {
            zip.write(chunk, &mut out)?;
            flush_if_full(&mut out, sink).await?;
        }
        zip.end(&mut out)?;
    }
    for planned in &contents.parts {
        write_part(planned, blobs, &mut zip, &mut out, sink).await?;
    }
    zip.finish(&mut out)?;
    sink.send(&mut out).await
}

async fn flush_if_full(out: &mut Vec<u8>, sink: &mut VolumeSink) -> Result<(), ArchiveError> {
    if out.len() >= FLUSH_BYTES {
        sink.send(out).await?;
    }
    Ok(())
}

/// Copies a part into the archive, checking it against its record on the way: the manifest
/// vouches for these bytes.
async fn write_part(
    planned: &PlannedPart<'_>,
    blobs: &dyn BlobStore,
    zip: &mut ZipWriter,
    out: &mut Vec<u8>,
    sink: &mut VolumeSink,
) -> Result<(), ArchiveError> {
    let record = &planned.part.record;
    let key = blob_key(record.blob_key.clone())?;
    let mut body = blobs.get_stream(&key).await.map_err(|err| match err {
        BlobError::NotFound(_) => ArchiveError::MissingPart,
        err => ArchiveError::Blob(err),
    })?;
    let mut sha256 = Sha256::new();
    let mut read = 0u64;
    zip.begin(&planned.path, record.bytes, out)?;
    while let Some(chunk) = body.next().await {
        let chunk = chunk?;
        read = read.saturating_add(len(&chunk));
        if read > record.bytes {
            return Err(ArchiveError::PartMismatch);
        }
        sha256.update(&chunk);
        for piece in chunk.chunks(FLUSH_BYTES) {
            zip.write(piece, out)?;
            flush_if_full(out, sink).await?;
        }
    }
    zip.end(out)?;
    if read != record.bytes || hex(sha256.finalize().as_ref()) != record.sha256 {
        return Err(ArchiveError::PartMismatch);
    }
    Ok(())
}

/// Lowercase hex of `bytes`.
fn hex(bytes: &[u8]) -> String {
    const DIGITS: &[u8; 16] = b"0123456789abcdef";
    bytes
        .iter()
        .flat_map(|b| [DIGITS[usize::from(b >> 4)], DIGITS[usize::from(b & 15)]])
        .map(char::from)
        .collect()
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::HashSet;
    use std::io::{Cursor, Read as _};
    use std::path::PathBuf;
    use std::sync::Arc;

    use async_trait::async_trait;
    use dsr_blob::FsBlobStore;
    use dsr_core::{
        ErasePolicy, ExportPolicy, PartRecord, Partition, RowSink, Section, SectionErrorKind,
        SectionInfo, SubjectRef,
    };
    use time::macros::datetime;

    use super::*;
    use crate::keys::tests::ring;
    use crate::seal::{SealedVolume, open_volume};

    const AS_OF: OffsetDateTime = datetime!(2026-12-01 10:20:30 UTC);

    pub(crate) struct TestSection {
        name: &'static str,
        pub(crate) purpose: String,
        pub(crate) policy: ExportPolicy,
    }

    impl TestSection {
        pub(crate) fn new(name: &'static str) -> Self {
            Self {
                name,
                purpose: "purpose".to_owned(),
                policy: ExportPolicy::Exported,
            }
        }
    }

    #[async_trait]
    impl Section for TestSection {
        fn name(&self) -> &str {
            self.name
        }
        fn describe(&self) -> SectionInfo {
            SectionInfo::new(self.purpose.clone(), "consent", "a year", "nobody")
        }
        fn export_policy(&self) -> ExportPolicy {
            self.policy.clone()
        }
        fn erase_policy(&self) -> ErasePolicy {
            ErasePolicy::Cascade
        }
        async fn plan(
            &self,
            _subject: &SubjectRef,
            _as_of: OffsetDateTime,
        ) -> Result<Vec<Partition>, SectionError> {
            Ok(Vec::new())
        }
        async fn extract(
            &self,
            _subject: &SubjectRef,
            _partition: &Partition,
            _sink: &mut dyn RowSink,
        ) -> Result<(), SectionError> {
            Ok(())
        }
    }

    pub(crate) fn registry(sections: impl IntoIterator<Item = TestSection>) -> SectionRegistry {
        let sections = sections
            .into_iter()
            .map(|section| -> Arc<dyn Section> { Arc::new(section) })
            .collect();
        SectionRegistry::new(sections).expect("registry")
    }

    struct FixedClock;

    impl Clock for FixedClock {
        fn now(&self) -> OffsetDateTime {
            AS_OF
        }
    }

    struct Scratch {
        dir: PathBuf,
        blobs: FsBlobStore,
    }

    impl Scratch {
        fn new() -> Self {
            let name = format!("dsr-archive-test-{}", uuid::Uuid::new_v4());
            let dir = std::env::temp_dir().join(name);
            let blobs = FsBlobStore::new(&dir).expect("blob store");
            Self { dir, blobs }
        }

        async fn part(&self, section: &str, seq: u32, data: Vec<u8>) -> JobPart {
            let key = format!("jobs/j/sections/section-{section}/part-{seq:05}.ndjson");
            let record = PartRecord {
                sha256: hex(Sha256::digest(&data).as_ref()),
                rows: 1,
                bytes: len(&data),
                blob_key: key.clone(),
            };
            let body: ByteStream = Box::pin(stream::iter([Ok(Bytes::from(data))]));
            let key = BlobKey::new(key).expect("key");
            self.blobs.put_stream(&key, body).await.expect("put part");
            JobPart {
                section: section.to_owned(),
                seq,
                record,
            }
        }

        async fn assemble(
            &self,
            cap: u64,
            registry: &SectionRegistry,
            parts: &[JobPart],
        ) -> Result<Vec<NewArtifact>, ArchiveError> {
            let config = ArchiveConfig {
                prefix: "host".to_owned(),
                volume_max_bytes: cap,
            };
            let job = ArchiveJob {
                job: JobId::from_uuid(uuid::Uuid::from_u128(7)),
                lease: LeaseId::new(),
                as_of: AS_OF,
                registry,
                parts,
            };
            let terms = Terms {
                ttl: Duration::from_secs(3600),
                max_downloads: 3,
            };
            let keys = ring("k1", &[("k1", 1)]);
            assemble(&config, job, terms, &self.blobs, &keys, &FixedClock).await
        }

        async fn open(&self, artifact: &NewArtifact) -> Vec<u8> {
            let sealed = SealedVolume {
                artifact: artifact.id,
                volume: artifact.volume,
                blob_key: artifact.blob_key.clone(),
                wrapped_key: artifact.wrapped_key.clone(),
                bytes: artifact.bytes,
            };
            let keys = ring("k1", &[("k1", 1)]);
            let mut body = open_volume(&self.blobs, &keys, &sealed)
                .await
                .expect("open");
            let mut out = Vec::new();
            while let Some(chunk) = body.next().await {
                out.extend_from_slice(&chunk.expect("chunk"));
            }
            assert_eq!(len(&out), artifact.bytes);
            assert_eq!(hex(Sha256::digest(&out).as_ref()), artifact.sha256);
            out
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    fn read_entry(archive: &[u8], name: &str) -> Vec<u8> {
        let mut reader = ::zip::ZipArchive::new(Cursor::new(archive)).expect("archive");
        let mut out = Vec::new();
        reader
            .by_name(name)
            .expect("entry")
            .read_to_end(&mut out)
            .expect("entry reads");
        out
    }

    /// Data DEFLATE cannot shrink, so a volume's size is close to its planned bound.
    fn noise(seed: u32, len: usize) -> Vec<u8> {
        let mut state = seed | 1;
        std::iter::repeat_with(|| {
            state ^= state << 13;
            state ^= state >> 17;
            state ^= state << 5;
            state.to_le_bytes()[1]
        })
        .take(len)
        .collect()
    }

    #[tokio::test]
    async fn volumes_match_their_manifest_and_respect_the_cap() {
        const CAP: u64 = 200_000;
        let scratch = Scratch::new();
        let mut excluded = TestSection::new("secrets");
        excluded.policy = ExportPolicy::Excluded {
            reason: "credentials".to_owned(),
        };
        let registry = registry([TestSection::new("profile"), excluded]);
        let mut parts = Vec::new();
        for seq in 0..7 {
            parts.push(scratch.part("profile", seq, noise(seq + 1, 60_000)).await);
        }
        let artifacts = scratch
            .assemble(CAP, &registry, &parts)
            .await
            .expect("assemble");
        assert!(artifacts.len() > 1, "the cap must force a split");

        let mut seen = HashSet::new();
        for (number, artifact) in (1u32..).zip(&artifacts) {
            assert_eq!(artifact.volume, number);
            assert!(artifact.bytes <= CAP, "volume {number} exceeds the cap");
            let archive = scratch.open(artifact).await;
            let manifest: serde_json::Value =
                serde_json::from_slice(&read_entry(&archive, MANIFEST_NAME)).expect("manifest");
            assert_eq!(manifest["schema_version"], 1);
            assert_eq!(
                manifest["volumes"].as_array().map(Vec::len),
                Some(artifacts.len())
            );
            assert_eq!(manifest["sections"][1]["policy"], "excluded");
            assert_eq!(manifest["sections"][1]["reason"], "credentials");
            let listed = &manifest["volumes"][usize::try_from(number - 1).expect("index")];
            assert_eq!(
                listed["file_name"],
                format!("host-export-{}-{number:03}.zip", uuid::Uuid::from_u128(7))
            );
            let reader = ::zip::ZipArchive::new(Cursor::new(&archive)).expect("archive");
            let names: Vec<String> = reader
                .file_names()
                .map(|name| name.expect("name").into_owned())
                .collect();
            let expected: Vec<&str> = listed["entries"]
                .as_array()
                .expect("entries")
                .iter()
                .filter_map(serde_json::Value::as_str)
                .collect();
            assert_eq!(names, expected);
            let readme = String::from_utf8(read_entry(&archive, README_NAME)).expect("UTF-8");
            assert!(readme.contains("<h3>profile</h3>"));
            for part in manifest["parts"].as_array().expect("parts") {
                if part["volume"] != number {
                    continue;
                }
                let path = part["path"].as_str().expect("path").to_owned();
                let data = read_entry(&archive, &path);
                assert_eq!(part["sha256"], hex(Sha256::digest(&data).as_ref()));
                assert_eq!(part["bytes"], len(&data));
                assert!(seen.insert(path), "a part appears in two volumes");
            }
        }
        assert_eq!(seen.len(), parts.len());
    }

    #[tokio::test]
    async fn an_oversized_part_is_not_split() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let mut parts = Vec::new();
        for (seq, size) in [(0, 10), (1, 90_000), (2, 10)] {
            parts.push(scratch.part("profile", seq, noise(seq + 1, size)).await);
        }
        let artifacts = scratch
            .assemble(50_000, &registry, &parts)
            .await
            .expect("assemble");
        assert_eq!(artifacts.len(), 3);
        let archive = scratch.open(&artifacts[1]).await;
        assert_eq!(
            read_entry(&archive, "sections/profile/part-00002.ndjson").len(),
            90_000
        );
    }

    #[tokio::test]
    async fn an_export_without_rows_still_has_a_volume() {
        let scratch = Scratch::new();
        let artifacts = scratch
            .assemble(1_000_000, &registry([TestSection::new("profile")]), &[])
            .await
            .expect("assemble");
        assert_eq!(artifacts.len(), 1);
        let archive = scratch.open(&artifacts[0]).await;
        let reader = ::zip::ZipArchive::new(Cursor::new(&archive)).expect("archive");
        assert_eq!(reader.len(), 2);
    }

    #[tokio::test]
    async fn identical_input_gives_identical_archives() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let parts = [scratch.part("profile", 0, noise(1, 80_000)).await];
        let first = scratch
            .assemble(1_000_000, &registry, &parts)
            .await
            .expect("assemble");
        let second = scratch
            .assemble(1_000_000, &registry, &parts)
            .await
            .expect("assemble");
        assert_eq!(first[0].sha256, second[0].sha256);
        assert_ne!(first[0].id, second[0].id);
    }

    /// Pins the manifest vouching for bytes nobody checked: a part that changed on disk after it
    /// was recorded must fail the assembly.
    #[tokio::test]
    async fn an_altered_part_fails_the_assembly() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        for change in [
            |r: &mut PartRecord| r.bytes += 1,
            |r: &mut PartRecord| {
                r.sha256 = "0".repeat(64);
            },
        ] {
            let mut part = scratch.part("profile", 0, noise(1, 80_000)).await;
            change(&mut part.record);
            let result = scratch.assemble(1_000_000, &registry, &[part]).await;
            assert!(matches!(result, Err(ArchiveError::PartMismatch)));
        }
    }

    #[tokio::test]
    async fn a_missing_part_fails_permanently() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let mut part = scratch.part("profile", 0, noise(1, 10)).await;
        part.record.blob_key.push_str(".gone");
        let err = scratch
            .assemble(1_000_000, &registry, &[part])
            .await
            .expect_err("missing part");
        assert_eq!(SectionError::from(err).kind, SectionErrorKind::Permanent);
    }

    /// Pins zip-slip: a section name that is not a plain identifier must never become a path.
    #[tokio::test]
    async fn a_section_name_that_could_shape_a_path_is_refused() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        for name in ["", "..", "../x", "a/b", "a\\b", "c:", "dash-ed", "Upper"] {
            let mut part = scratch.part("profile", 0, noise(1, 10)).await;
            name.clone_into(&mut part.section);
            let result = scratch.assemble(1_000_000, &registry, &[part]).await;
            assert!(
                matches!(result, Err(ArchiveError::SectionName(_))),
                "{name:?}"
            );
        }
    }

    #[test]
    fn a_cap_below_four_parts_is_refused() {
        assert!(ArchiveConfig::new("host", 400, 100).is_ok());
        assert_eq!(
            ArchiveConfig::new("host", 399, 100),
            Err(InvalidArchiveConfig::VolumeCap {
                cap: 399,
                minimum: 400
            })
        );
        assert!(ArchiveConfig::new("Ho/st", 400, 100).is_err());
    }
}
