//! Artifacts: the sealed volumes a finished export offers for download, and their removal.

use std::time::Duration;

use async_trait::async_trait;
use time::OffsetDateTime;

use crate::blob::{BlobKey, InvalidBlobKey};
use crate::id::{ArtifactId, JobId, LeaseId};
use crate::keys::WrappedKey;
use crate::placement::StoreId;
use crate::store::StoreError;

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
    /// The key that opens it, wrapped.
    pub wrapped_key: WrappedKey,
    /// Lowercase hex sha256 of the plaintext archive.
    pub sha256: String,
    /// Size of the plaintext archive in bytes.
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
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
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
}
