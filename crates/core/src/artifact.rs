//! Artifacts: the sealed volumes a finished export offers for download, and their removal.

use std::time::Duration;

use async_trait::async_trait;
use time::OffsetDateTime;

use crate::blob::{BlobKey, InvalidBlobKey};
use crate::id::{ArtifactId, JobId, LeaseId};
use crate::keys::WrappedKey;
use crate::placement::StoreId;
use crate::store::StoreError;

/// How a volume is packaged for the subject. Recorded per artifact, so volumes written before a
/// host changed its format are still served as what they are.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(rename_all = "snake_case")
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub enum DeliveryFormat {
    /// A ZIP64 archive sealed with chunked AES-256-GCM under a wrapped data key. Only the host
    /// can open it, so it streams every download itself.
    #[default]
    Sealed,
    /// A ZIP archive whose entries are encrypted with AES-256 in the AE-2 scheme common archive
    /// tools read (7-Zip among them), under a per-volume password. The password is wrapped like a data key; the
    /// archive itself can be served straight from the blob store.
    AesZip,
}

impl DeliveryFormat {
    /// The stored name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Sealed => "sealed",
            Self::AesZip => "aes_zip",
        }
    }

    /// Parses a stored name.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "sealed" => Some(Self::Sealed),
            "aes_zip" => Some(Self::AesZip),
            _ => None,
        }
    }
}

/// A volume an assemble task wrote, recorded when the task completes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewArtifact {
    /// Chosen before the volume is sealed: its ciphertext is bound to it.
    pub id: ArtifactId,
    /// Position among the job's volumes, from 1.
    pub volume: u32,
    /// The store the sealed volume was written to.
    pub store: StoreId,
    /// Where the sealed volume is stored.
    pub blob_key: String,
    /// How the volume is packaged.
    pub format: DeliveryFormat,
    /// The key that opens it, wrapped: the data key of a [`DeliveryFormat::Sealed`] volume, the
    /// password of a [`DeliveryFormat::AesZip`] one.
    pub wrapped_key: WrappedKey,
    /// Lowercase hex sha256 of the archive the subject receives.
    pub sha256: String,
    /// Size of the archive the subject receives, in bytes.
    pub bytes: u64,
    /// When it stops being downloadable and is purged.
    pub expires_at: OffsetDateTime,
    /// Downloads it allows before it is purged.
    pub max_downloads: u32,
}

/// The prefix an assemble task writes its volumes under. The claim's lease is part of it, so a
/// worker that lost its lease cannot replace the volumes the new owner recorded.
///
/// # Errors
/// Returns [`InvalidBlobKey`], which a job and lease id cannot cause.
pub fn artifact_prefix(job: JobId, lease: LeaseId) -> Result<BlobKey, InvalidBlobKey> {
    BlobKey::new(format!("jobs/{job}/archive/{lease}"))
}

/// Why an artifact is purged.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PurgeReason {
    /// Past its expiry.
    Expired,
    /// Downloaded as often as it allows.
    Exhausted,
    /// Purged early on request; only its blob is left to delete.
    Requested,
}

impl PurgeReason {
    /// The stored name, which is also the metric label.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Expired => "expired",
            Self::Exhausted => "exhausted",
            Self::Requested => "requested",
        }
    }

    /// Parses a stored name.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "expired" => Some(Self::Expired),
            "exhausted" => Some(Self::Exhausted),
            "requested" => Some(Self::Requested),
            _ => None,
        }
    }
}

/// One artifact a sweeper has claimed to purge.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PurgeClaim {
    /// Fencing token: finishing the purge must present it.
    pub claim: uuid::Uuid,
    /// The artifact.
    pub artifact: ArtifactId,
    /// The job it belongs to.
    pub job: JobId,
    /// Its volume number.
    pub volume: u32,
    /// The store holding the blob.
    pub store: StoreId,
    /// The blob to delete.
    pub blob_key: String,
    /// Why it is purged.
    pub reason: PurgeReason,
}

/// Holds the orphan sweep to one process at a time; dropping it lets the next one in.
///
/// # Errors
/// [`StoreError::Backend`] when the backing store fails.
#[async_trait]
pub trait OrphanLock: Send {
    /// The `keys` listed in `store` that nothing refers to there: no part or artifact recorded in
    /// that store under the key (an artifact only while it still holds its blob), and no job under
    /// `jobs/<id>/` that is still queued or running and may yet record them. An artifact whose
    /// blob deletion was recorded at or after `listed_at` still counts: a purge running beside
    /// the sweep deleted that blob after the listing saw it. Runs on the lock's own connection,
    /// so a pool of one connection is enough.
    async fn unreferenced(
        &mut self,
        store: &StoreId,
        keys: &[String],
        listed_at: OffsetDateTime,
    ) -> Result<Vec<String>, StoreError>;
}

/// What the sweeper needs from the store.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when the backing store fails and
/// [`StoreError::Corrupt`] when a stored value does not parse.
#[async_trait]
pub trait ArtifactStore: Send + Sync {
    /// Claims up to `limit` artifacts whose blob is due for deletion, for `lease`. An artifact
    /// another sweeper is claiming is skipped. An exhausted artifact is due `drain` after its
    /// last download, so the blob is not removed under a reader that has yet to open it.
    async fn claim_purges(
        &self,
        drain: Duration,
        lease: Duration,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<PurgeClaim>, StoreError>;

    /// Records that a claimed artifact's blob is gone. `false` when the claim was lost, in which
    /// case another sweeper finishes, and audits, the purge.
    async fn finish_purge(
        &self,
        claim: &PurgeClaim,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError>;

    /// Takes the orphan sweep's lock, or `None` while another process holds it.
    async fn lock_orphans(&self) -> Result<Option<Box<dyn OrphanLock>>, StoreError>;

    /// Deletes up to `limit` jobs that ended before `ended_before`, oldest first, and returns
    /// how many it deleted. Only a job whose blob sweeps are done (see
    /// [`BLOB_SWEEPS`](crate::BLOB_SWEEPS)), none of whose artifacts still has its blob and none
    /// of whose deliveries is still queued or leased is deleted, so nothing it removes can still
    /// be downloaded, delivered or resumed. A failed erasure is never deleted: its subject stays
    /// frozen until an operator retries it. Its tasks,
    /// parts, artifacts, tickets and erasure exemptions go with it; its audit trail stays. A job
    /// another process is changing is skipped.
    async fn prune_jobs(&self, ended_before: OffsetDateTime, limit: u32)
    -> Result<u64, StoreError>;
}
