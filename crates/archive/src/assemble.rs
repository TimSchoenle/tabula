//! Assembles a job's parts into sealed volumes, streaming each from blob store to blob store.

use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use sha2::{Digest as _, Sha256};
use tabula_core::{
    ArtifactId, BlobClass, BlobError, BlobKey, BlobStores, ByteStream, Clock, DeliveryFormat,
    JobId, JobPart, KeyProvider, LeaseId, NewArtifact, PlaceRequest, Region, SectionError,
    SectionRegistry, StoreId, WrappedKey, artifact_prefix,
};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};

use crate::aes_zip::{generate_password, password_context, password_text};
use crate::encode::{ColumnScan, Converter, ExportEncoding};
use crate::keys::generate_data_key;
use crate::manifest::{self, Described, MANIFEST_NAME, Placed};
use crate::metrics::{ARTIFACT_BYTES, ASSEMBLE_DURATION};
use crate::part::PartKey;
use crate::plan::{self, PlannedPart};
use crate::readme::{self, README_NAME};
use crate::seal::{Sealer, context, sealed_len};
use crate::zip::{
    DEFAULT_LEVEL, EncodedEntry, Encoding, EntryEncoder, ZipOptions, ZipWriter, entry_bound,
};

/// Sealed chunks buffered between the archive writer and the blob store.
const CHANNEL_DEPTH: usize = 4;
/// Archive bytes collected before they are sealed and sent.
const FLUSH_BYTES: usize = 64 * 1024;
/// Smallest volume cap, in largest parts.
const MIN_PARTS_PER_VOLUME: u64 = 4;

/// Most parts one volume compresses at once.
pub const MAX_PARALLEL_ENTRIES: u32 = 64;
/// The default memory ceiling of compression, [`ArchiveConfig::with_parallel_compression`].
pub const DEFAULT_COMPRESSION_MEMORY: u64 = 64 * 1024 * 1024;
/// Memory each part being compressed needs at least: its input batch, the chunk it is sending,
/// and one queued chunk.
const MEMORY_PER_ENTRY: u64 = 3 * DEFLATE_BATCH as u64;
/// Most chunks one part may queue, far below what Tokio's channels accept on any target.
const MAX_QUEUE: u64 = 1 << 16;

/// Settings of every archive a host writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArchiveConfig {
    prefix: String,
    volume_max_bytes: u64,
    compression_level: u32,
    format: DeliveryFormat,
    parallel_entries: u32,
    compression_memory: u64,
    encoding: ExportEncoding,
}

/// How a volume's parts are compressed side by side.
#[derive(Clone, Copy, Debug)]
struct Parallel {
    /// Parts compressed at once.
    entries: usize,
    /// Encoded chunks of about [`DEFLATE_BATCH`] each that a part waiting its turn may queue.
    queue: usize,
}

/// Error returned for archive settings that cannot work.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidArchiveConfig {
    /// The file name prefix is not a plain lowercase name.
    #[error("archive prefix {0:?} must be 1 to 32 of [a-z0-9-]")]
    Prefix(String),
    /// The DEFLATE level is above 9.
    #[error("compression level {0} is outside 0..=9")]
    CompressionLevel(u32),
    /// A volume could not hold a few parts of the largest size.
    #[error("a volume cap of {cap} bytes is below {minimum}, four parts of the largest size")]
    VolumeCap {
        /// The rejected cap.
        cap: u64,
        /// The smallest accepted cap.
        minimum: u64,
    },
    /// The number of parts compressed at once is 0 or above [`MAX_PARALLEL_ENTRIES`].
    #[error("parallel entries {0} is outside 1..={MAX_PARALLEL_ENTRIES}")]
    ParallelEntries(u32),
    /// The memory ceiling cannot hold the parts compressed at once.
    #[error("a compression memory of {memory} bytes is below {minimum}, 3 MiB per parallel entry")]
    CompressionMemory {
        /// The rejected ceiling.
        memory: u64,
        /// The smallest accepted ceiling.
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
            compression_level: DEFAULT_LEVEL,
            format: DeliveryFormat::Sealed,
            parallel_entries: 1,
            compression_memory: DEFAULT_COMPRESSION_MEMORY,
            encoding: ExportEncoding::Ndjson,
        })
    }

    /// Compresses up to `entries` parts of a volume at once, each on its own blocking thread,
    /// within about `memory` bytes. The default, 1 entry, compresses one part after the other.
    ///
    /// DEFLATE is nearly all of assembly's CPU time, so a volume of several parts assembles up
    /// to `entries` times faster on as many cores. The output is the same archive either way:
    /// parts keep their order. The part being appended streams straight into the volume; a part
    /// compressed ahead of its turn queues its output and stops once its share of `memory` is
    /// full, and a finished part holds its place until it is appended, so memory stays bounded
    /// however large the parts are. `memory` covers each part's 1 MiB input batch, the 1 MiB
    /// chunk it is handing over, and its queued output; DEFLATE's own state, a few hundred KiB
    /// per part, comes on top. Assembly runs on the runtime's blocking pool, whose size caps the
    /// threads actually used.
    ///
    /// # Errors
    /// [`InvalidArchiveConfig::ParallelEntries`] for 0 or more than [`MAX_PARALLEL_ENTRIES`]
    /// entries, [`InvalidArchiveConfig::CompressionMemory`] for less than 3 MiB per entry.
    pub fn with_parallel_compression(
        mut self,
        entries: u32,
        memory: u64,
    ) -> Result<Self, InvalidArchiveConfig> {
        if !(1..=MAX_PARALLEL_ENTRIES).contains(&entries) {
            return Err(InvalidArchiveConfig::ParallelEntries(entries));
        }
        let minimum = MEMORY_PER_ENTRY * u64::from(entries);
        if memory < minimum {
            return Err(InvalidArchiveConfig::CompressionMemory { memory, minimum });
        }
        self.parallel_entries = entries;
        self.compression_memory = memory;
        Ok(self)
    }

    /// Parts of a volume compressed at once.
    #[must_use]
    pub const fn parallel_entries(&self) -> u32 {
        self.parallel_entries
    }

    /// About how much memory compression may hold, in bytes.
    #[must_use]
    pub const fn compression_memory(&self) -> u64 {
        self.compression_memory
    }

    fn parallel(&self) -> Parallel {
        let entries = u64::from(self.parallel_entries.max(1));
        // Each part keeps one batch of input and one chunk on its way to the queue; the rest of
        // its share is queued output.
        let share = self.compression_memory / entries;
        let queue = (share.saturating_sub(2 * DEFLATE_BATCH as u64) / DEFLATE_BATCH as u64)
            .clamp(1, MAX_QUEUE);
        Parallel {
            entries: usize::try_from(entries).unwrap_or(1),
            queue: usize::try_from(queue).unwrap_or(1),
        }
    }

    /// Sets how volumes are packaged. [`DeliveryFormat::Sealed`], the default, seals each volume
    /// for the host to open and stream. [`DeliveryFormat::AesZip`] writes a ZIP whose entries
    /// are AES-256 encrypted (AE-2) under a random password per volume, which
    /// [`zip_password`](crate::zip_password) reveals for the host to show its subject; such a
    /// volume can be served straight from the blob store. Its entries are named by number
    /// (`parts/part-00001.ndjson`), since AE-2 leaves names readable; the manifest inside maps
    /// them to sections.
    #[must_use]
    pub const fn with_format(mut self, format: DeliveryFormat) -> Self {
        self.format = format;
        self
    }

    /// Sets how rows are written into part entries. [`ExportEncoding::Ndjson`], the default,
    /// copies parts as stored. [`ExportEncoding::Json`] and [`ExportEncoding::Csv`] convert
    /// them while they are compressed; the manifest needs each entry's size and digest first,
    /// so assembly reads every part once more beforehand, and twice for CSV, whose header needs
    /// the part's columns. CSV fails the export permanently on a row that is not a JSON object.
    #[must_use]
    pub const fn with_encoding(mut self, encoding: ExportEncoding) -> Self {
        self.encoding = encoding;
        self
    }

    /// How rows are written into part entries.
    #[must_use]
    pub const fn encoding(&self) -> ExportEncoding {
        self.encoding
    }

    /// How volumes are packaged.
    #[must_use]
    pub const fn format(&self) -> DeliveryFormat {
        self.format
    }

    /// The start of every volume's file name.
    #[must_use]
    pub fn prefix(&self) -> &str {
        &self.prefix
    }

    /// Sets the DEFLATE level of every entry: 0 stores the data in DEFLATE's uncompressed blocks,
    /// 9 compresses hardest. The default, 6, is zlib's. Parts that are already compressed gain
    /// little above 1, and assembly is CPU-bound on DEFLATE, so a lower level is faster.
    ///
    /// # Errors
    /// [`InvalidArchiveConfig::CompressionLevel`] for a level above 9.
    pub fn with_compression_level(mut self, level: u32) -> Result<Self, InvalidArchiveConfig> {
        if level > 9 {
            return Err(InvalidArchiveConfig::CompressionLevel(level));
        }
        self.compression_level = level;
        Ok(self)
    }

    fn zip_options(&self) -> ZipOptions {
        ZipOptions {
            level: self.compression_level,
            ..ZipOptions::default()
        }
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
    /// The download limit is zero or larger than the artifact store can record.
    #[error("download limit {0} is outside 1..=2147483647")]
    DownloadLimit(u32),
    /// The blob store stopped reading the volume; its own error says why.
    #[error("the blob writer stopped")]
    WriterStopped,
    /// A part's compression stopped before its entry was finished; its own error says why.
    #[error("a part's compression stopped")]
    CompressorStopped,
    /// A row of a part is not a JSON object, which [`ExportEncoding::Csv`] needs.
    #[error("a row of the export is not a JSON object, so it cannot be written as CSV")]
    RowNotObject,
}

impl From<ArchiveError> for SectionError {
    fn from(err: ArchiveError) -> Self {
        match err {
            ArchiveError::SectionName(_)
            | ArchiveError::TooManyVolumes
            | ArchiveError::MissingPart
            | ArchiveError::DownloadLimit(_)
            | ArchiveError::Manifest
            | ArchiveError::RowNotObject
            | ArchiveError::Blob(BlobError::Unplaceable(_)) => Self::permanent(err.to_string()),
            ArchiveError::Blob(_) | ArchiveError::Write(_) => {
                tracing::warn!(error = %err, "tabula archive I/O failed");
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
    /// The wrapped key the parts are sealed with ([`tabula_core::ClaimedTask::part_key`]);
    /// `None` for a job planned before parts were sealed, whose parts are plaintext.
    pub part_key: Option<&'a WrappedKey>,
    /// The job's region ([`tabula_core::ClaimedTask::region`]), which placement keeps the
    /// volumes in.
    pub region: Option<&'a Region>,
}

/// How long and how often the volumes can be downloaded.
///
/// With the `serde` feature it reads from configuration, the TTL written as a duration (`7d`).
/// Call [`validate`](Self::validate) after loading; [`assemble`] refuses a download limit the
/// artifact store cannot record either way.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct Terms {
    /// Time from the end of the assembly until the volumes expire: 1 second to 365 days.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub ttl: Duration,
    /// Downloads each volume allows: 1 to 2147483647, the artifact store's 32-bit count.
    #[cfg_attr(feature = "describe", config(range(min = 1, max = 2_147_483_647)))]
    pub max_downloads: u32,
}

/// The longest [`Terms::ttl`].
pub const MAX_TTL: Duration = Duration::from_hours(365 * 24);

/// Error returned for [`Terms`] that cannot be recorded or would never let a volume be fetched.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidTerms {
    /// The TTL is under a second or over [`MAX_TTL`].
    #[error("ttl {0:?} must be between 1s and {MAX_TTL:?}")]
    Ttl(Duration),
    /// The download limit is 0 or above `i32::MAX`.
    #[error("max_downloads {0} must be between 1 and {max}", max = i32::MAX)]
    MaxDownloads(u32),
}

impl Terms {
    /// Volumes that expire `ttl` after assembly and allow `max_downloads` downloads each.
    #[must_use]
    pub const fn new(ttl: Duration, max_downloads: u32) -> Self {
        Self { ttl, max_downloads }
    }

    /// Checks the TTL and the download limit. Nothing calls it implicitly: a host that loads the
    /// terms calls it once after loading.
    ///
    /// # Errors
    /// [`InvalidTerms::Ttl`] outside 1 second to [`MAX_TTL`]; [`InvalidTerms::MaxDownloads`]
    /// for 0 or a limit above `i32::MAX`.
    pub fn validate(&self) -> Result<(), InvalidTerms> {
        if self.ttl < Duration::from_secs(1) || self.ttl > MAX_TTL {
            return Err(InvalidTerms::Ttl(self.ttl));
        }
        if self.max_downloads == 0 || i32::try_from(self.max_downloads).is_err() {
            return Err(InvalidTerms::MaxDownloads(self.max_downloads));
        }
        Ok(())
    }
}

/// Writes the job's volumes and returns what to record about them.
///
/// Neither an archive nor a part is held in memory or written to local disk. Each part is read
/// from the store recorded for it, and the volumes go where `blobs` places a
/// [`BlobClass::Deliverable`] of the job.
///
/// # Errors
/// [`ArchiveError`] when a part is missing or altered, when storage fails, or when
/// `terms.max_downloads` is 0 or above `i32::MAX` (checked before anything is written). Volumes already
/// written stay under [`artifact_prefix`] for the caller to delete.
pub async fn assemble(
    config: &ArchiveConfig,
    job: ArchiveJob<'_>,
    terms: Terms,
    blobs: &BlobStores,
    keys: &dyn KeyProvider,
    clock: &dyn Clock,
) -> Result<Vec<NewArtifact>, ArchiveError> {
    // Checked before anything is written: the artifact store records the limit as a positive
    // 32-bit count, and a limit it rejects would fail every retry after the whole export is up.
    if terms.max_downloads == 0 || i32::try_from(terms.max_downloads).is_err() {
        return Err(ArchiveError::DownloadLimit(terms.max_downloads));
    }
    let started = Instant::now();
    let part_key = job
        .part_key
        .map(|wrapped| PartKey::unwrap(keys, job.job, wrapped))
        .transpose()
        .map_err(|_| ArchiveError::Key)?;
    let mut planned = plan::place(
        job.parts,
        config.format == DeliveryFormat::AesZip,
        config.encoding,
    )?;
    measure(
        &mut planned,
        (blobs, part_key.as_ref()),
        config.encoding,
        config.parallel().entries,
    )
    .await?;
    let sections = manifest::describe(job.registry);
    let volumes = split_to_fit(config, job, &sections, &mut planned)?;
    let manifest = render_manifest(config, job, &sections, volumes, &planned)?;
    let readme = readme::render(job.job, job.as_of, config.encoding, &sections, volumes);
    let mut written = Vec::new();
    for volume in 1..=volumes {
        let contents = Contents {
            manifest: &manifest,
            readme: &readme,
            parts: planned.iter().filter(|p| p.volume == volume).collect(),
        };
        written.push(
            write_volume(
                job,
                config,
                volume,
                &contents,
                (blobs, part_key.as_ref()),
                keys,
            )
            .await?,
        );
    }
    // Dated from the end, so a long assembly does not eat into the time to download it.
    let expires_at = time::Duration::try_from(terms.ttl)
        .ok()
        .and_then(|ttl| clock.now().checked_add(ttl))
        .ok_or_else(|| io::Error::other("the artifact lifetime is too long to represent"))?;
    crate::metrics::histogram!(ASSEMBLE_DURATION).record(started.elapsed().as_secs_f64());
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
    sections: &[Described<'_>],
    planned: &mut [PlannedPart<'_>],
) -> Result<u32, ArchiveError> {
    for (number, part) in (1u32..).zip(planned.iter_mut()) {
        part.volume = number;
    }
    let most = u32::try_from(planned.len())
        .map_err(|_| ArchiveError::TooManyVolumes)?
        .max(1);
    let manifest = render_manifest(config, job, sections, most, planned)?;
    let readme = readme::render(job.job, job.as_of, config.encoding, sections, most);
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
    sections: &[Described<'_>],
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
            bytes: p.bytes,
            sha256: &p.sha256,
        })
        .collect();
    manifest::render(
        job.job,
        job.as_of,
        config.encoding,
        sections,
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
    store: StoreId,
    blob_key: String,
    format: DeliveryFormat,
    wrapped_key: tabula_core::WrappedKey,
    sha256: String,
    bytes: u64,
}

impl Written {
    fn into_artifact(self, expires_at: OffsetDateTime, max_downloads: u32) -> NewArtifact {
        NewArtifact {
            id: self.id,
            volume: self.volume,
            store: self.store,
            blob_key: self.blob_key,
            format: self.format,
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
    config: &ArchiveConfig,
    volume: u32,
    contents: &Contents<'_>,
    (blobs, part_key): (&BlobStores, Option<&PartKey>),
    keys: &dyn KeyProvider,
) -> Result<Written, ArchiveError> {
    let (store_id, target) = blobs
        .place(&PlaceRequest::new(BlobClass::Deliverable, job.job).with_region(job.region))
        .map_err(ArchiveError::Blob)?;
    let id = ArtifactId::new();
    let prefix = artifact_prefix(job.job, job.lease).map_err(|e| ArchiveError::Blob(e.into()))?;
    let format = config.format;
    let mut zip = ZipWriter::new(job.as_of, config.zip_options());
    let (wrapped_key, sealer, key) = if format == DeliveryFormat::AesZip {
        let secret = generate_password();
        let wrapped_key = keys
            .wrap(&secret, &password_context(id, volume))
            .map_err(|_| ArchiveError::Key)?;
        zip = zip.with_password(&password_text(&secret));
        let key = blob_key(format!("{prefix}/volume-{volume:03}.zip"))?;
        (wrapped_key, None, key)
    } else {
        let data_key = generate_data_key();
        let wrapped_key = keys
            .wrap(&data_key, &context(id, volume))
            .map_err(|_| ArchiveError::Key)?;
        let sealer = Sealer::new(&data_key, id, volume).map_err(|_| ArchiveError::Key)?;
        let key = blob_key(format!("{prefix}/volume-{volume:03}.zip.enc"))?;
        (wrapped_key, Some(sealer), key)
    };

    let (tx, rx) = mpsc::channel(CHANNEL_DEPTH);
    let body: ByteStream = Box::pin(stream::unfold(rx, |mut rx| async move {
        rx.recv().await.map(|item| (item, rx))
    }));
    let producer_failed = AtomicBool::new(false);
    let produce = async {
        let mut sink = VolumeSink {
            tx,
            sealer,
            sha256: Sha256::new(),
            bytes: 0,
        };
        let result = write_contents(
            zip,
            contents,
            (blobs, part_key),
            (config.parallel(), config.encoding),
            &mut sink,
        )
        .await;
        match result {
            Ok(()) => sink.finish().await,
            Err(err) => {
                producer_failed.store(true, Ordering::Release);
                // Fails the write, so the blob store discards the partial volume.
                let failed = io::Error::other("the archive could not be produced");
                let _ = sink.tx.send(Err(failed)).await;
                Err(err)
            }
        }
    };
    let mut produce = std::pin::pin!(produce);
    let mut store = std::pin::pin!(target.put_stream(&key, body));
    // A write that fails on its own abandons the producer at once: it may be waiting on a part
    // read that the closed channel never wakes. When the producer has failed first, the write's
    // error is only the echo of it, so the producer's own error is awaited and kept.
    let (produced, stored) = tokio::select! {
        biased;
        stored = &mut store => match stored {
            Err(err) if !producer_failed.load(Ordering::Acquire) => {
                return Err(ArchiveError::Blob(err));
            }
            stored => (produce.await, stored),
        },
        produced = &mut produce => (produced, store.await),
    };
    let (sha256, bytes) = match (produced, stored) {
        (Err(ArchiveError::WriterStopped) | Ok(_), Err(err)) => {
            return Err(ArchiveError::Blob(err));
        }
        (Err(err), _) => return Err(err),
        (Ok((sha256, bytes)), Ok(meta)) => {
            let stored = if format == DeliveryFormat::AesZip {
                bytes
            } else {
                sealed_len(bytes)
            };
            if meta.bytes != stored {
                return Err(io::Error::other("the stored volume has the wrong size").into());
            }
            (sha256, bytes)
        }
    };
    #[expect(
        clippy::cast_precision_loss,
        reason = "a histogram sample; volumes are far below 2^53 bytes"
    )]
    crate::metrics::histogram!(ARTIFACT_BYTES).record(bytes as f64);
    Ok(Written {
        id,
        volume,
        store: store_id,
        blob_key: key.as_str().to_owned(),
        format,
        wrapped_key,
        sha256,
        bytes,
    })
}

/// Hashes and seals archive bytes on their way to the blob store. An AES ZIP is its own
/// encryption, so it goes unsealed.
struct VolumeSink {
    tx: mpsc::Sender<io::Result<Bytes>>,
    sealer: Option<Sealer>,
    sha256: Sha256,
    bytes: u64,
}

impl VolumeSink {
    /// Seals and sends what `archive` holds, leaving it empty.
    async fn send(&mut self, archive: &mut Vec<u8>) -> Result<(), ArchiveError> {
        self.sha256.update(&archive);
        self.bytes += len(archive);
        let Some(cipher) = &mut self.sealer else {
            return self.forward(std::mem::take(archive)).await;
        };
        let mut sealed = Vec::with_capacity(archive.len() + FLUSH_BYTES);
        cipher.push(archive, &mut sealed)?;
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
        if let Some(sealer) = sealer {
            let mut sealed = Vec::new();
            sealer.finish(&mut sealed)?;
            tx.send(Ok(sealed.into()))
                .await
                .map_err(|_| ArchiveError::WriterStopped)?;
        }
        Ok((hex(sha256.finalize().as_ref()), bytes))
    }
}

async fn write_contents(
    zip: ZipWriter,
    contents: &Contents<'_>,
    source: Sources<'_>,
    (parallel, export): (Parallel, ExportEncoding),
    sink: &mut VolumeSink,
) -> Result<(), ArchiveError> {
    let encoding = zip.encoding().clone();
    let mut archive = Archive::new(zip);
    for (name, data) in [
        (MANIFEST_NAME, contents.manifest),
        (README_NAME, contents.readme.as_bytes()),
    ] {
        archive.begin(name, len(data))?;
        // Compressed batch by batch on blocking threads like the parts, so a large manifest
        // neither stalls the runtime nor sits in memory twice.
        let mut out = Vec::new();
        let mut encoder = Some(encoding.encoder(&mut out));
        for piece in data.chunks(DEFLATE_BATCH) {
            let mut batch = piece.to_vec();
            deflate(&mut encoder, &mut batch, &mut out).await?;
            archive.data(&out, sink).await?;
            out.clear();
        }
        let entry = encoder.take().ok_or_else(lost)?.finish(&mut out)?;
        archive.data(&out, sink).await?;
        archive.end(entry)?;
    }

    // Each part is compressed by its own task, up to `parallel.entries` at once, into a queue of
    // at most `parallel.queue` chunks; the archive takes the parts' queues in order. The part at
    // the head is drained as it is compressed, so it never waits on the others, and a part behind
    // it stops once its queue is full. A task keeps its slot until its part has been appended,
    // not just compressed, so finished parts waiting their turn count against the limit too:
    // memory stays bounded however large the parts are. Tasks start in order, so the head part
    // always holds a slot.
    let mut queues = Vec::with_capacity(contents.parts.len());
    let mut compressors = Vec::with_capacity(contents.parts.len());
    for planned in &contents.parts {
        let (tx, rx) = mpsc::channel(parallel.queue);
        let (appended_tx, appended_rx) = oneshot::channel::<()>();
        queues.push((rx, appended_tx));
        let compress = compress_part(planned, source, (&encoding, export), tx);
        compressors.push(async move {
            compress.await?;
            // An error from the receiver means the appender is gone, which ends this part too.
            let _ = appended_rx.await;
            Ok::<_, ArchiveError>(())
        });
    }
    let compress = stream::iter(compressors)
        .buffer_unordered(parallel.entries)
        .try_for_each(|()| std::future::ready(Ok(())));
    let append = async {
        for (planned, (queue, appended)) in contents.parts.iter().zip(queues) {
            archive.begin(&planned.path, planned.bytes)?;
            let entry = drain(queue, &mut archive, sink).await?;
            archive.end(entry)?;
            // The compressor may have stopped waiting after an error elsewhere.
            let _ = appended.send(());
        }
        Ok::<_, ArchiveError>(archive)
    };
    // The appender ends on its own when a compressor fails (its queue closes), and every
    // compressor ends once the appender is gone (its queue's receiver drops), so joining both
    // cannot hang. Whichever failed first is the cause: the appender's `CompressorStopped` is the
    // echo of a compressor's error, and a compressor that could not send is the echo of the
    // appender's.
    let (compressed, appended) = futures::future::join(compress, append).await;
    let archive = match (compressed, appended) {
        (Ok(()), Ok(archive)) => archive,
        (_, Err(err)) if !matches!(err, ArchiveError::CompressorStopped) => return Err(err),
        (Err(err), _) | (Ok(()), Err(err)) => return Err(err),
    };
    archive.finish(sink).await
}

/// What a part's compressor sends the archive: a chunk of encoded data, then the entry's
/// descriptor fields.
enum Encoded {
    Data(Vec<u8>),
    Done(EncodedEntry),
}

/// Appends a part's encoded chunks as they arrive and returns its descriptor fields.
async fn drain(
    mut queue: mpsc::Receiver<Encoded>,
    archive: &mut Archive,
    sink: &mut VolumeSink,
) -> Result<EncodedEntry, ArchiveError> {
    while let Some(message) = queue.recv().await {
        match message {
            Encoded::Data(chunk) => archive.data(&chunk, sink).await?,
            Encoded::Done(entry) => return Ok(entry),
        }
    }
    // The compressor stopped without finishing; its own error is reported instead of this.
    Err(ArchiveError::CompressorStopped)
}

/// Input gathered before it is compressed: large enough that moving the work to a blocking
/// thread costs little next to the work itself.
const DEFLATE_BATCH: usize = 1024 * 1024;

/// Reads a part and hands each chunk to `each`, checking the whole against the part's record
/// before it returns. A part that is longer than recorded fails as soon as it is.
async fn read_part(
    part: &JobPart,
    (blobs, part_key): Sources<'_>,
    mut each: impl AsyncFnMut(&[u8]) -> Result<(), ArchiveError>,
) -> Result<(), ArchiveError> {
    let record = &part.record;
    let key = blob_key(record.blob_key.clone())?;
    let source = blobs.get(&record.store).map_err(ArchiveError::Blob)?;
    let stored = source.get_stream(&key).await.map_err(|err| match err {
        BlobError::NotFound(_) => ArchiveError::MissingPart,
        err => ArchiveError::Blob(err),
    })?;
    let mut body = match part_key {
        Some(part_key) => part_key
            .open(&record.blob_key, stored)
            .map_err(|_| ArchiveError::Key)?,
        None => stored,
    };
    let mut sha256 = Sha256::new();
    let mut read = 0u64;
    while let Some(chunk) = body.next().await {
        // A part that fails to authenticate is not the one recorded.
        let chunk = chunk.map_err(|err| match err.kind() {
            io::ErrorKind::InvalidData => ArchiveError::PartMismatch,
            _ => ArchiveError::Write(err),
        })?;
        read = read.saturating_add(len(&chunk));
        if read > record.bytes {
            return Err(ArchiveError::PartMismatch);
        }
        sha256.update(&chunk);
        each(&chunk).await?;
    }
    if read != record.bytes || hex(sha256.finalize().as_ref()) != record.sha256 {
        return Err(ArchiveError::PartMismatch);
    }
    Ok(())
}

/// Where parts are read from: the stores, and the job's part key when its parts are sealed.
type Sources<'a> = (&'a BlobStores, Option<&'a PartKey>);

/// Works out the size and digest of every part's entry in `encoding`, which the manifest lists
/// before any entry is written, and scans CSV columns. NDJSON entries are the parts as stored,
/// so nothing is read for them. Reads up to `entries` parts at once.
async fn measure(
    planned: &mut [PlannedPart<'_>],
    sources: Sources<'_>,
    encoding: ExportEncoding,
    entries: usize,
) -> Result<(), ArchiveError> {
    if encoding == ExportEncoding::Ndjson {
        return Ok(());
    }
    stream::iter(
        planned
            .iter_mut()
            .map(|part| measure_part(part, sources, encoding)),
    )
    .buffer_unordered(entries)
    .try_for_each(|()| std::future::ready(Ok(())))
    .await
}

async fn measure_part(
    planned: &mut PlannedPart<'_>,
    sources: Sources<'_>,
    encoding: ExportEncoding,
) -> Result<(), ArchiveError> {
    if encoding == ExportEncoding::Csv {
        let mut scan = ColumnScan::default();
        read_part(planned.part, sources, async |chunk| scan.push(chunk)).await?;
        planned.columns = Some(scan.finish()?);
    }
    let mut converter = Converter::new(encoding, planned.columns.clone());
    let mut sha256 = Sha256::new();
    let mut bytes = 0u64;
    let mut buf = Vec::new();
    converter.start(&mut buf);
    sha256.update(&buf);
    bytes = bytes.saturating_add(len(&buf));
    read_part(planned.part, sources, async |chunk| {
        let data = converter.push(chunk, &mut buf)?;
        sha256.update(data);
        bytes = bytes.saturating_add(len(data));
        Ok(())
    })
    .await?;
    buf.clear();
    converter.finish(&mut buf)?;
    sha256.update(&buf);
    planned.bytes = bytes.saturating_add(len(&buf));
    planned.sha256 = hex(sha256.finalize().as_ref());
    Ok(())
}

/// Reads a part, checks it against its record, converts it to the archive's encoding, and
/// compresses it batch by batch on blocking threads, sending the encoded chunks to the archive.
/// DEFLATE is nearly all of assembly's CPU time, so it stays off the runtime's workers, which
/// would otherwise stall every other task they run for the length of an export. The converted
/// data is checked against what [`measure`] found, since the manifest already lists it; NDJSON
/// entries are the parts as stored, so their record already is that check.
async fn compress_part(
    planned: &PlannedPart<'_>,
    sources: Sources<'_>,
    (encoding, export): (&Encoding, ExportEncoding),
    queue: mpsc::Sender<Encoded>,
) -> Result<(), ArchiveError> {
    // The encoder's header (an AE-2 salt and verifier) goes before the data.
    let mut out = Vec::new();
    let encoder = encoding.encoder(&mut out);
    let mut deflater = Deflater {
        encoder: Some(encoder),
        batch: Vec::with_capacity(DEFLATE_BATCH),
        out,
        queue: &queue,
    };
    if export == ExportEncoding::Ndjson {
        // The entry is the part as stored, which `read_part` already checks against its record.
        read_part(planned.part, sources, async |chunk| {
            deflater.feed(chunk).await
        })
        .await?;
        return deflater.finish().await;
    }
    let mut converter = Converter::new(export, planned.columns.clone());
    let mut sha256 = Sha256::new();
    let mut written = 0u64;
    let mut buf = Vec::new();
    converter.start(&mut buf);
    sha256.update(&buf);
    written = written.saturating_add(len(&buf));
    deflater.feed(&buf).await?;
    read_part(planned.part, sources, async |chunk| {
        let data = converter.push(chunk, &mut buf)?;
        sha256.update(data);
        written = written.saturating_add(len(data));
        deflater.feed(data).await
    })
    .await?;
    buf.clear();
    converter.finish(&mut buf)?;
    sha256.update(&buf);
    written = written.saturating_add(len(&buf));
    deflater.feed(&buf).await?;
    if written != planned.bytes || hex(sha256.finalize().as_ref()) != planned.sha256 {
        return Err(ArchiveError::PartMismatch);
    }
    deflater.finish().await
}

/// Gathers a part's data into batches and compresses each on a blocking thread.
struct Deflater<'q> {
    encoder: Option<EntryEncoder>,
    batch: Vec<u8>,
    out: Vec<u8>,
    queue: &'q mpsc::Sender<Encoded>,
}

impl Deflater<'_> {
    async fn feed(&mut self, mut data: &[u8]) -> Result<(), ArchiveError> {
        while !data.is_empty() {
            let room = DEFLATE_BATCH - self.batch.len();
            let (now, rest) = data.split_at(room.min(data.len()));
            self.batch.extend_from_slice(now);
            data = rest;
            if self.batch.len() == DEFLATE_BATCH {
                deflate(&mut self.encoder, &mut self.batch, &mut self.out).await?;
                send(self.queue, Encoded::Data(std::mem::take(&mut self.out))).await?;
            }
        }
        Ok(())
    }

    async fn finish(mut self) -> Result<(), ArchiveError> {
        deflate(&mut self.encoder, &mut self.batch, &mut self.out).await?;
        let encoder = self.encoder.take().ok_or_else(lost)?;
        let entry = encoder.finish(&mut self.out)?;
        send(self.queue, Encoded::Data(self.out)).await?;
        send(self.queue, Encoded::Done(entry)).await
    }
}

/// Compresses what `batch` holds on a blocking thread, appending the output to `out`.
async fn deflate(
    encoder: &mut Option<EntryEncoder>,
    batch: &mut Vec<u8>,
    out: &mut Vec<u8>,
) -> Result<(), ArchiveError> {
    if batch.is_empty() {
        return Ok(());
    }
    let mut taken = encoder.take().ok_or_else(lost)?;
    let mut input = std::mem::take(batch);
    let mut output = std::mem::take(out);
    let (taken, input, output, written) = tokio::task::spawn_blocking(move || {
        let written = taken.write(&input, &mut output);
        input.clear();
        (taken, input, output, written)
    })
    .await
    .map_err(|_| io::Error::other("the compression thread panicked"))?;
    *encoder = Some(taken);
    *batch = input;
    *out = output;
    written?;
    Ok(())
}

async fn send(queue: &mpsc::Sender<Encoded>, message: Encoded) -> Result<(), ArchiveError> {
    if matches!(&message, Encoded::Data(chunk) if chunk.is_empty()) {
        return Ok(());
    }
    queue
        .send(message)
        .await
        .map_err(|_| ArchiveError::WriterStopped)
}

/// The archive being written: the writer and the output not yet sent on.
struct Archive {
    zip: ZipWriter,
    out: Vec<u8>,
}

impl Archive {
    fn new(zip: ZipWriter) -> Self {
        Self {
            zip,
            out: Vec::new(),
        }
    }

    fn begin(&mut self, name: &str, size: u64) -> io::Result<()> {
        self.zip.begin(name, size, &mut self.out)
    }

    /// Appends encoded data of the open entry, passing on full output.
    async fn data(&mut self, data: &[u8], sink: &mut VolumeSink) -> Result<(), ArchiveError> {
        self.zip.data(data, &mut self.out)?;
        if self.out.len() >= FLUSH_BYTES {
            sink.send(&mut self.out).await?;
        }
        Ok(())
    }

    fn end(&mut self, entry: EncodedEntry) -> io::Result<()> {
        self.zip.end(entry, &mut self.out)
    }

    async fn finish(mut self, sink: &mut VolumeSink) -> Result<(), ArchiveError> {
        self.zip.finish(&mut self.out)?;
        sink.send(&mut self.out).await
    }
}

fn lost() -> io::Error {
    io::Error::other("the entry was lost to a failed compression")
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
    use tabula_blob::FsBlobStore;
    use tabula_core::{
        BlobMeta, BlobStore, ErasePolicy, ExportPolicy, ExtractContext, Location, PartRecord,
        Partition, Placement, PlanContext, RowSink, Section, SectionErrorKind, SectionInfo,
        Unplaceable,
    };
    use time::macros::datetime;

    use super::*;
    use crate::keys::tests::ring;
    use crate::seal::{SealedVolume, open_volume};

    const AS_OF: OffsetDateTime = datetime!(2026-12-01 10:20:30 UTC);

    #[test]
    fn a_compression_level_above_nine_is_refused() {
        let config = ArchiveConfig::new("host", 1 << 30, 1 << 20).expect("config");
        assert_eq!(
            config
                .clone()
                .with_compression_level(9)
                .map(|c| c.compression_level),
            Ok(9)
        );
        assert_eq!(
            config
                .with_compression_level(10)
                .map(|c| c.compression_level),
            Err(InvalidArchiveConfig::CompressionLevel(10))
        );
    }

    pub(crate) struct TestSection {
        name: &'static str,
        pub(crate) purpose: String,
        pub(crate) policy: ExportPolicy,
        pub(crate) erase: ErasePolicy,
    }

    impl TestSection {
        pub(crate) fn new(name: &'static str) -> Self {
            Self {
                name,
                purpose: "purpose".to_owned(),
                policy: ExportPolicy::Exported,
                erase: ErasePolicy::Cascade,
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
            self.erase.clone()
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
        /// `blobs` as the only store.
        stores: BlobStores,
        /// The job's part key; `None` writes plaintext parts, as a job planned before parts
        /// were sealed has.
        part_key: Option<(PartKey, WrappedKey)>,
        format: DeliveryFormat,
        /// Parts compressed at once, and the memory they share.
        parallel: (u32, u64),
        encoding: ExportEncoding,
    }

    const JOB: u128 = 7;

    impl Scratch {
        fn new() -> Self {
            let keys = ring("k1", &[("k1", 1)]);
            let part_key = PartKey::generate(&keys, JobId::from_uuid(uuid::Uuid::from_u128(JOB)))
                .expect("part key");
            let mut scratch = Self::plaintext();
            scratch.part_key = Some(part_key);
            scratch
        }

        fn plaintext() -> Self {
            let name = format!("tabula-archive-test-{}", uuid::Uuid::new_v4());
            let dir = std::env::temp_dir().join(name);
            let blobs = FsBlobStore::new(&dir).expect("blob store");
            Self {
                dir,
                stores: BlobStores::single(Arc::new(blobs.clone())),
                blobs,
                part_key: None,
                format: DeliveryFormat::Sealed,
                parallel: (1, DEFAULT_COMPRESSION_MEMORY),
                encoding: ExportEncoding::Ndjson,
            }
        }

        async fn part(&self, section: &str, seq: u32, data: Vec<u8>) -> JobPart {
            let key = format!("jobs/j/sections/section-{section}/part-{seq:05}.ndjson");
            let record = PartRecord {
                store: StoreId::default_store(),
                sha256: hex(Sha256::digest(&data).as_ref()),
                rows: 1,
                bytes: len(&data),
                blob_key: key.clone(),
            };
            let mut body: ByteStream = Box::pin(stream::iter([Ok(Bytes::from(data))]));
            if let Some((part_key, _)) = &self.part_key {
                body = part_key.seal(&key, body).expect("seal");
            }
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
            self.assemble_with(cap, registry, parts, 3, &self.stores)
                .await
        }

        async fn assemble_with(
            &self,
            cap: u64,
            registry: &SectionRegistry,
            parts: &[JobPart],
            max_downloads: u32,
            blobs: &BlobStores,
        ) -> Result<Vec<NewArtifact>, ArchiveError> {
            let config = ArchiveConfig {
                prefix: "host".to_owned(),
                volume_max_bytes: cap,
                compression_level: DEFAULT_LEVEL,
                format: self.format,
                parallel_entries: 1,
                compression_memory: DEFAULT_COMPRESSION_MEMORY,
                encoding: self.encoding,
            }
            .with_parallel_compression(self.parallel.0, self.parallel.1)
            .expect("parallel settings");
            let job = ArchiveJob {
                job: JobId::from_uuid(uuid::Uuid::from_u128(JOB)),
                lease: LeaseId::new(),
                as_of: AS_OF,
                registry,
                parts,
                part_key: self.part_key.as_ref().map(|(_, wrapped)| wrapped),
                region: None,
            };
            let terms = Terms::new(Duration::from_secs(3600), max_downloads);
            let keys = ring("k1", &[("k1", 1)]);
            assemble(&config, job, terms, blobs, &keys, &FixedClock).await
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
            assert_eq!(manifest["schema_version"], 2);
            assert_eq!(manifest["encoding"], "ndjson");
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

    /// Pins parallel compression: parts compressed side by side make the same archive, byte
    /// for byte, as one after the other, including parts larger than a part's queue share.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn parallel_compression_writes_the_same_archive() {
        let mut scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let mut parts = Vec::new();
        for (seq, size) in [
            (0, 3 << 20),
            (1, 10),
            (2, 5 << 20),
            (3, 70_000),
            (4, 2 << 20),
        ] {
            parts.push(scratch.part("profile", seq, noise(seq + 1, size)).await);
        }
        let mut archives = Vec::new();
        // One after the other; four at once in the least memory they accept, so parts behind
        // the head fill their one-chunk queue and wait; and more entries than parts.
        for parallel in [
            (1, DEFAULT_COMPRESSION_MEMORY),
            (4, 12 << 20),
            (16, 64 << 20),
        ] {
            scratch.parallel = parallel;
            let artifacts = scratch
                .assemble(1 << 30, &registry, &parts)
                .await
                .expect("assemble");
            assert_eq!(artifacts.len(), 1);
            archives.push(scratch.open(&artifacts[0]).await);
        }
        assert!(archives.windows(2).all(|pair| pair[0] == pair[1]));
        assert_eq!(
            read_entry(&archives[1], "sections/profile/part-00003.ndjson"),
            noise(3, 5 << 20)
        );
    }

    /// A part that fails while others compress fails the volume with its own error, not with
    /// the appender's echo of it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_failing_part_among_parallel_ones_reports_its_own_error() {
        let mut scratch = Scratch::new();
        scratch.parallel = (4, DEFAULT_COMPRESSION_MEMORY);
        let registry = registry([TestSection::new("profile")]);
        let mut parts = Vec::new();
        for seq in 0..4 {
            parts.push(scratch.part("profile", seq, noise(seq + 1, 2 << 20)).await);
        }
        parts[2].record.blob_key.push_str(".gone");
        let result = scratch.assemble(1 << 30, &registry, &parts).await;
        assert!(
            matches!(result, Err(ArchiveError::MissingPart)),
            "{result:?}"
        );
        parts[2] = scratch.part("profile", 2, noise(3, 2 << 20)).await;
        parts[3].record.sha256 = "0".repeat(64);
        let result = scratch.assemble(1 << 30, &registry, &parts).await;
        assert!(
            matches!(result, Err(ArchiveError::PartMismatch)),
            "{result:?}"
        );
    }

    #[test]
    fn parallel_settings_are_checked_and_shared_out() {
        let config = ArchiveConfig::new("host", 1 << 30, 1 << 20).expect("config");
        assert_eq!(
            config.clone().with_parallel_compression(0, 1 << 30),
            Err(InvalidArchiveConfig::ParallelEntries(0))
        );
        assert_eq!(
            config.clone().with_parallel_compression(65, 1 << 30),
            Err(InvalidArchiveConfig::ParallelEntries(65))
        );
        assert_eq!(
            config.clone().with_parallel_compression(4, (12 << 20) - 1),
            Err(InvalidArchiveConfig::CompressionMemory {
                memory: (12 << 20) - 1,
                minimum: 12 << 20
            })
        );
        let parallel = config
            .with_parallel_compression(4, 64 << 20)
            .expect("valid")
            .parallel();
        assert_eq!((parallel.entries, parallel.queue), (4, 14));
        let tight = ArchiveConfig::new("host", 1 << 30, 1 << 20)
            .expect("config")
            .with_parallel_compression(1, 3 << 20)
            .expect("valid")
            .parallel();
        assert_eq!(tight.queue, 1);
        let huge = ArchiveConfig::new("host", 1 << 30, 1 << 20)
            .expect("config")
            .with_parallel_compression(1, u64::MAX)
            .expect("valid")
            .parallel();
        assert_eq!(huge.queue, 1 << 16);
    }

    /// Pins zip-slip: a section name that is not a plain identifier must never become a path.
    #[tokio::test]
    async fn a_section_name_that_could_shape_a_path_is_refused() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        for name in ["", "..", "../x", "a/b", "a\\b", "c:", "Upper", "a.b", "con"] {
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

    /// Pins the registry and assembly agreeing on names: a section the registry accepts, with a
    /// hyphen in its name, must assemble instead of failing every retry.
    #[tokio::test]
    async fn a_hyphenated_section_is_assembled() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("order-history")]);
        let part = scratch.part("order-history", 0, noise(1, 10)).await;
        let artifacts = scratch
            .assemble(1_000_000, &registry, &[part])
            .await
            .expect("assembled");
        let archive = scratch.open(&artifacts[0]).await;
        assert_eq!(
            read_entry(&archive, "sections/order-history/part-00001.ndjson"),
            noise(1, 10)
        );
    }

    /// A job planned before parts were sealed has plaintext parts and no part key; it still
    /// assembles.
    #[tokio::test]
    async fn plaintext_parts_of_an_older_job_assemble() {
        let scratch = Scratch::plaintext();
        let registry = registry([TestSection::new("profile")]);
        let part = scratch.part("profile", 0, noise(2, 1_000)).await;
        let artifacts = scratch
            .assemble(1_000_000, &registry, &[part])
            .await
            .expect("assembled");
        let archive = scratch.open(&artifacts[0]).await;
        assert_eq!(
            read_entry(&archive, "sections/profile/part-00001.ndjson"),
            noise(2, 1_000)
        );
    }

    /// Parts are stored sealed: their bytes on disk are not the rows.
    #[tokio::test]
    async fn parts_are_not_stored_in_plaintext() {
        let scratch = Scratch::new();
        let rows = b"{\"email\":\"subject@example.org\"}\n".repeat(100);
        let part = scratch.part("profile", 0, rows.clone()).await;
        let stored = std::fs::read(scratch.dir.join(&part.record.blob_key)).expect("stored part");
        assert_eq!(len(&stored), crate::sealed_part_len(len(&rows)));
        assert!(!stored.windows(9).any(|w| w == b"subject@e"));
    }

    /// Pins a part sealed under another job's key: it must not assemble.
    #[tokio::test]
    async fn a_part_under_another_jobs_key_fails() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let part = scratch.part("profile", 0, noise(3, 100)).await;
        let keys = ring("k1", &[("k1", 1)]);
        let (_, other) = PartKey::generate(&keys, JobId::new()).expect("other key");
        let job = ArchiveJob {
            job: JobId::from_uuid(uuid::Uuid::from_u128(JOB)),
            lease: LeaseId::new(),
            as_of: AS_OF,
            registry: &registry,
            parts: std::slice::from_ref(&part),
            part_key: Some(&other),
            region: None,
        };
        let config = ArchiveConfig::new("host", 1_000_000, 1_000).expect("config");
        let terms = Terms::new(Duration::from_secs(3600), 3);
        let result = assemble(&config, job, terms, &scratch.stores, &keys, &FixedClock).await;
        assert!(matches!(result, Err(ArchiveError::Key)), "{result:?}");
    }

    fn files_under(dir: &std::path::Path) -> usize {
        std::fs::read_dir(dir).map_or(0, |entries| {
            entries
                .filter_map(Result::ok)
                .map(|entry| {
                    let path = entry.path();
                    if path.is_dir() { files_under(&path) } else { 1 }
                })
                .sum()
        })
    }

    /// Pins a download limit the artifact store cannot record: it must fail permanently before
    /// any volume is written, not after the whole export is up and on every retry.
    #[tokio::test]
    async fn an_unrecordable_download_limit_fails_before_writing() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let part = scratch.part("profile", 0, noise(1, 10)).await;
        let before = files_under(&scratch.dir);
        for limit in [0, u32::try_from(i32::MAX).expect("fits") + 1, u32::MAX] {
            let err = scratch
                .assemble_with(
                    1_000_000,
                    &registry,
                    std::slice::from_ref(&part),
                    limit,
                    &scratch.stores,
                )
                .await
                .expect_err("limit refused");
            assert!(matches!(err, ArchiveError::DownloadLimit(l) if l == limit));
            assert_eq!(SectionError::from(err).kind, SectionErrorKind::Permanent);
            assert_eq!(files_under(&scratch.dir), before, "a volume was written");
        }
        let max = u32::try_from(i32::MAX).expect("fits");
        let artifacts = scratch
            .assemble_with(1_000_000, &registry, &[part], max, &scratch.stores)
            .await
            .expect("largest limit");
        assert_eq!(artifacts[0].max_downloads, max);
    }

    /// Counts how often the archive asks for the section's description and policy.
    struct CountingSection {
        policies: std::sync::atomic::AtomicUsize,
        descriptions: std::sync::atomic::AtomicUsize,
    }

    #[async_trait]
    impl Section for CountingSection {
        fn name(&self) -> &'static str {
            "profile"
        }
        fn describe(&self) -> SectionInfo {
            let n = self.descriptions.fetch_add(1, Ordering::Relaxed);
            SectionInfo::new("x".repeat(n * 10_000), "consent", "a year", "nobody")
        }
        fn export_policy(&self) -> ExportPolicy {
            let n = self.policies.fetch_add(1, Ordering::Relaxed);
            ExportPolicy::Excluded {
                reason: "y".repeat(n * 10_000),
            }
        }
        fn erase_policy(&self) -> ErasePolicy {
            ErasePolicy::Cascade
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

    /// Pins the volume cap against a section that answers differently each time: the manifest
    /// and README room is reserved before the final files are rendered, so both must come from
    /// one answer, or a longer second answer pushes a volume past the cap.
    #[tokio::test]
    async fn each_section_is_described_once_per_assembly() {
        let scratch = Scratch::new();
        let section = Arc::new(CountingSection {
            policies: std::sync::atomic::AtomicUsize::new(0),
            descriptions: std::sync::atomic::AtomicUsize::new(0),
        });
        let registry =
            SectionRegistry::new(vec![Arc::clone(&section) as Arc<dyn Section>]).expect("registry");
        let part = scratch.part("profile", 0, noise(1, 10)).await;
        scratch
            .assemble(1_000_000, &registry, &[part])
            .await
            .expect("assembled");
        assert_eq!(section.policies.load(Ordering::Relaxed), 1);
        assert_eq!(section.descriptions.load(Ordering::Relaxed), 1);
    }

    /// Reads that never answer, and writes that fail at once.
    struct StalledReads(FsBlobStore);

    #[async_trait]
    impl BlobStore for StalledReads {
        async fn put_stream(
            &self,
            _key: &BlobKey,
            _body: ByteStream,
        ) -> Result<BlobMeta, BlobError> {
            Err(BlobError::Io(io::Error::other("bucket gone")))
        }
        async fn get_stream(&self, _key: &BlobKey) -> Result<ByteStream, BlobError> {
            Ok(Box::pin(stream::pending()))
        }
        async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
            self.0.head(key).await
        }
        async fn delete(&self, key: &BlobKey) -> Result<(), BlobError> {
            self.0.delete(key).await
        }
        async fn list_before(
            &self,
            prefix: &BlobKey,
            cutoff: OffsetDateTime,
        ) -> Result<tabula_core::KeyStream, BlobError> {
            self.0.list_before(prefix, cutoff).await
        }
        async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
            self.0.delete_prefix(prefix).await
        }
    }

    /// Pins a failed volume write while the producer waits on a part read: the closed channel
    /// never wakes that read, so the assembly must abandon the producer and report the storage
    /// error instead of holding its worker slot.
    #[tokio::test]
    async fn a_failed_volume_write_abandons_a_stalled_part_read() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let part = scratch.part("profile", 0, noise(1, 10)).await;
        let stalled = BlobStores::single(Arc::new(StalledReads(scratch.blobs.clone())));
        let result = tokio::time::timeout(
            Duration::from_secs(5),
            scratch.assemble_with(1_000_000, &registry, &[part], 3, &stalled),
        )
        .await
        .expect("the assembly ended");
        assert!(matches!(result, Err(ArchiveError::Blob(_))), "{result:?}");
    }

    /// Parts in one store, deliverables in another.
    #[derive(Debug)]
    struct ByClass;

    impl Placement for ByClass {
        fn place(&self, request: &PlaceRequest<'_>) -> Result<Location, Unplaceable> {
            let id = match request.class {
                BlobClass::Deliverable => "deliverables",
                _ => "parts",
            };
            Ok(Location::new(StoreId::new(id).expect("id")))
        }
    }

    /// Pins the recorded store: a part is read from the store its record names, and a volume is
    /// written where the placement puts deliverables and records that store, even though the
    /// part's store is the first one listed.
    #[tokio::test]
    async fn parts_are_read_from_their_store_and_volumes_go_where_placed() {
        let scratch = Scratch::new();
        let registry = registry([TestSection::new("profile")]);
        let mut part = scratch.part("profile", 0, noise(1, 10)).await;
        part.record.store = StoreId::new("parts").expect("id");
        let deliverables = Scratch::plaintext();
        let stores = BlobStores::new(
            [
                (
                    StoreId::new("deliverables").expect("id"),
                    Arc::new(deliverables.blobs.clone()) as Arc<dyn BlobStore>,
                ),
                (
                    StoreId::new("parts").expect("id"),
                    Arc::new(scratch.blobs.clone()) as Arc<dyn BlobStore>,
                ),
            ],
            Arc::new(ByClass),
        )
        .expect("stores");
        let artifacts = scratch
            .assemble_with(
                1_000_000,
                &registry,
                std::slice::from_ref(&part),
                3,
                &stores,
            )
            .await
            .expect("assembled");
        assert_eq!(artifacts.len(), 1);
        assert_eq!(artifacts[0].store.as_str(), "deliverables");
        let key = BlobKey::new(artifacts[0].blob_key.clone()).expect("key");
        assert!(deliverables.blobs.head(&key).await.expect("head").is_some());
        assert_eq!(scratch.blobs.head(&key).await.expect("head"), None);

        part.record.store = StoreId::new("nowhere").expect("id");
        let err = scratch
            .assemble_with(
                1_000_000,
                &registry,
                std::slice::from_ref(&part),
                3,
                &stores,
            )
            .await
            .expect_err("an unknown store fails");
        assert!(
            matches!(err, ArchiveError::Blob(BlobError::UnknownStore(ref id)) if id == "nowhere"),
            "{err:?}"
        );
    }

    /// Reads an AES ZIP volume straight from the blob store, as a presigned URL would serve it.
    async fn stored(scratch: &Scratch, artifact: &NewArtifact) -> Vec<u8> {
        let key = BlobKey::new(artifact.blob_key.clone()).expect("key");
        let mut body = scratch.blobs.get_stream(&key).await.expect("stored volume");
        let mut out = Vec::new();
        while let Some(chunk) = body.next().await {
            out.extend_from_slice(&chunk.expect("chunk"));
        }
        assert_eq!(len(&out), artifact.bytes);
        assert_eq!(hex(Sha256::digest(&out).as_ref()), artifact.sha256);
        out
    }

    fn password_of(artifact: &NewArtifact) -> String {
        use secrecy::ExposeSecret as _;
        let deliverable = tabula_core::Deliverable {
            artifact: artifact.id,
            volume: artifact.volume,
            format: artifact.format,
            wrapped_key: artifact.wrapped_key.clone(),
        };
        crate::zip_password(&ring("k1", &[("k1", 1)]), &deliverable)
            .expect("password")
            .expose_secret()
            .to_owned()
    }

    fn decrypt_entry(archive: &[u8], name: &str, password: &str) -> std::io::Result<Vec<u8>> {
        let mut reader = ::zip::ZipArchive::new(Cursor::new(archive)).expect("archive");
        let mut entry = reader
            .by_name_decrypt(name, password.as_bytes())
            .map_err(std::io::Error::other)?;
        let mut out = Vec::new();
        entry.read_to_end(&mut out)?;
        Ok(out)
    }

    /// An AES ZIP volume is stored as is, under a password of its own: an independent reader
    /// opens every entry with it, refuses a wrong one, and sees only numbered entry names.
    #[tokio::test]
    async fn aes_zip_volumes_open_with_their_password_and_name_no_section() {
        const CAP: u64 = 200_000;
        let mut scratch = Scratch::new();
        scratch.format = DeliveryFormat::AesZip;
        let registry = registry([TestSection::new("health-records")]);
        let mut parts = Vec::new();
        for seq in 0..5 {
            parts.push(
                scratch
                    .part("health-records", seq, noise(seq + 1, 60_000))
                    .await,
            );
        }
        let artifacts = scratch
            .assemble(CAP, &registry, &parts)
            .await
            .expect("assemble");
        assert!(artifacts.len() >= 2, "{} volumes", artifacts.len());
        let mut seen = 0;
        let mut passwords = HashSet::new();
        for artifact in &artifacts {
            assert_eq!(artifact.format, DeliveryFormat::AesZip);
            assert!(
                artifact.blob_key.ends_with("/volume-001.zip")
                    || artifact.blob_key.ends_with("/volume-002.zip")
                    || artifact.blob_key.ends_with("/volume-003.zip"),
                "{}",
                artifact.blob_key
            );
            let archive = stored(&scratch, artifact).await;
            assert!(len(&archive) <= CAP, "{} > {CAP}", archive.len());
            let password = password_of(artifact);
            assert!(
                passwords.insert(password.clone()),
                "each volume has its own"
            );
            let reader = ::zip::ZipArchive::new(Cursor::new(&archive)).expect("archive");
            let names: Vec<String> = reader
                .file_names()
                .map(|n| n.expect("name").into_owned())
                .collect();
            assert!(
                names.iter().all(|n| !n.contains("health")),
                "entry names are readable without the password: {names:?}"
            );
            let manifest = decrypt_entry(&archive, MANIFEST_NAME, &password).expect("manifest");
            let manifest: serde_json::Value = serde_json::from_slice(&manifest).expect("json");
            for name in names.iter().filter(|n| n.starts_with("parts/")) {
                let data = decrypt_entry(&archive, name, &password).expect("part");
                let index: usize = name["parts/part-".len()..name.len() - ".ndjson".len()]
                    .parse()
                    .expect("number");
                assert_eq!(data, noise(u32::try_from(index).expect("index"), 60_000));
                assert!(manifest.to_string().contains(&**name), "{name}");
                seen += 1;
            }
            let wrong: String = password.chars().rev().collect();
            assert!(decrypt_entry(&archive, README_NAME, &wrong).is_err());
        }
        assert_eq!(seen, parts.len());
    }

    const ROWS: &[u8] = b"{\"id\":1,\"name\":\"Ada\"}\n{\"id\":2,\"note\":\"a,b\"}\n";

    #[tokio::test]
    async fn csv_and_json_entries_are_converted_and_listed_as_written() {
        let expected = [
            (
                ExportEncoding::Json,
                "[\n{\"id\":1,\"name\":\"Ada\"},\n{\"id\":2,\"note\":\"a,b\"}\n]\n",
            ),
            (
                ExportEncoding::Csv,
                "id,name,note\r\n1,Ada,\r\n2,,\"a,b\"\r\n",
            ),
        ];
        for (encoding, text) in expected {
            for parallel in [(1, DEFAULT_COMPRESSION_MEMORY), (4, 12 * 1024 * 1024)] {
                let mut scratch = Scratch::new();
                scratch.encoding = encoding;
                scratch.parallel = parallel;
                let registry = registry([TestSection::new("profile")]);
                let mut parts = Vec::new();
                for seq in 0..3 {
                    parts.push(scratch.part("profile", seq, ROWS.to_vec()).await);
                }
                let artifacts = scratch
                    .assemble(1 << 20, &registry, &parts)
                    .await
                    .expect("assemble");
                let archive = scratch.open(&artifacts[0]).await;
                let manifest: serde_json::Value =
                    serde_json::from_slice(&read_entry(&archive, MANIFEST_NAME)).expect("json");
                assert_eq!(manifest["encoding"], encoding.as_str());
                let listed = manifest["parts"].as_array().expect("parts");
                assert_eq!(listed.len(), 3);
                for (seq, entry) in (1..).zip(listed) {
                    let path = format!("sections/profile/part-{seq:05}.{}", encoding.extension());
                    assert_eq!(entry["path"], path.as_str());
                    let data = read_entry(&archive, &path);
                    assert_eq!(String::from_utf8_lossy(&data), text, "{encoding:?}");
                    assert_eq!(entry["bytes"], len(&data));
                    assert_eq!(
                        entry["sha256"],
                        hex(Sha256::digest(&data).as_ref()).as_str()
                    );
                    assert_eq!(entry["rows"], 1, "the section's row count is kept");
                }
            }
        }
    }

    #[tokio::test]
    async fn aes_zip_entries_take_the_encodings_extension() {
        let mut scratch = Scratch::new();
        scratch.format = DeliveryFormat::AesZip;
        scratch.encoding = ExportEncoding::Csv;
        let registry = registry([TestSection::new("profile")]);
        let parts = vec![scratch.part("profile", 0, ROWS.to_vec()).await];
        let artifacts = scratch
            .assemble(1 << 20, &registry, &parts)
            .await
            .expect("assemble");
        let archive = stored(&scratch, &artifacts[0]).await;
        let password = password_of(&artifacts[0]);
        let data = decrypt_entry(&archive, "parts/part-00001.csv", &password).expect("entry");
        assert_eq!(data, b"id,name,note\r\n1,Ada,\r\n2,,\"a,b\"\r\n");
    }

    #[tokio::test]
    async fn a_row_that_is_no_object_fails_a_csv_export_permanently() {
        let mut scratch = Scratch::new();
        scratch.encoding = ExportEncoding::Csv;
        let registry = registry([TestSection::new("profile")]);
        let parts = vec![
            scratch
                .part("profile", 0, b"{\"id\":1}\n[1,2]\n".to_vec())
                .await,
        ];
        let before = files_under(&scratch.dir);
        let err = scratch
            .assemble(1 << 20, &registry, &parts)
            .await
            .expect_err("not CSV");
        assert!(matches!(err, ArchiveError::RowNotObject), "{err:?}");
        assert_eq!(SectionError::from(err).kind, SectionErrorKind::Permanent);
        assert_eq!(files_under(&scratch.dir), before, "no volume was written");
    }

    /// 7-Zip is what most subjects will open a volume with. Runs where `7z` is installed; CI
    /// installs it and sets `TABULA_REQUIRE_7Z`, so a missing binary fails there instead.
    #[tokio::test]
    async fn seven_zip_tests_an_aes_zip_volume() {
        let available = std::process::Command::new("7z")
            .arg("i")
            .output()
            .is_ok_and(|o| o.status.success());
        if !available {
            assert!(
                std::env::var_os("TABULA_REQUIRE_7Z").is_none(),
                "TABULA_REQUIRE_7Z is set but 7z cannot run"
            );
            return;
        }
        let mut scratch = Scratch::new();
        scratch.format = DeliveryFormat::AesZip;
        let registry = registry([TestSection::new("profile")]);
        let parts = vec![
            scratch
                .part("profile", 0, b"{\"name\":\"x\"}\n".repeat(500))
                .await,
            scratch.part("profile", 1, noise(9, 70_000)).await,
        ];
        let artifacts = scratch
            .assemble(10_000_000, &registry, &parts)
            .await
            .expect("assemble");
        let [artifact] = artifacts.as_slice() else {
            panic!("one volume expected, got {}", artifacts.len());
        };
        let path = scratch.dir.join("download.zip");
        std::fs::write(&path, stored(&scratch, artifact).await).expect("write");
        let test = |password: &str| {
            std::process::Command::new("7z")
                .arg("t")
                .arg(format!("-p{password}"))
                .arg(&path)
                .output()
                .expect("7z runs")
        };
        let password = password_of(artifact);
        let good = test(&password);
        assert!(
            good.status.success(),
            "{}",
            String::from_utf8_lossy(&good.stdout)
        );
        let listing = String::from_utf8_lossy(&good.stdout);
        assert!(listing.contains("Everything is Ok"), "{listing}");
        let wrong: String = password.chars().rev().collect();
        assert!(!test(&wrong).status.success(), "a wrong password fails");
    }
}
