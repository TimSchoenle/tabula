//! The expiry sweeper: deletes the blobs of artifacts past their use, and blobs nothing refers to.
//!
//! Safe to run in any number of processes: artifacts are claimed one sweeper at a time, and the
//! orphan pass runs under the store's lock.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use dsr_core::{
    ArtifactStore, BlobError, BlobKey, BlobStore, Clock, PurgeClaim, PurgeReason, StoreError,
};
use futures::StreamExt as _;
use tokio_util::sync::CancellationToken;

use crate::metrics::ARTIFACTS_PURGED;

/// Keys checked against the store at once.
const ORPHAN_BATCH: usize = 256;

/// Host callback for the audit trail.
#[async_trait]
pub trait PurgeAudit: Send + Sync {
    /// An artifact expired or ran out of downloads and its blob is gone. Called at most
    /// once per artifact (a crash right after the delete loses it), and not for one purged on request, which the host audited when it was asked.
    async fn purged(&self, purge: &PurgeClaim);
}

/// Timings of a [`Sweeper`].
#[derive(Clone, Copy, Debug)]
pub struct SweeperConfig {
    /// Wait between passes.
    pub interval: Duration,
    /// Age at which a blob nothing refers to is deleted.
    pub orphan_grace: Duration,
    /// Wait after the last download of an exhausted artifact, so its reader has opened the blob.
    pub drain: Duration,
    /// How long a claimed purge may take before another sweeper retries it.
    pub claim_lease: Duration,
    /// Artifacts claimed at once.
    pub batch: u32,
}

impl SweeperConfig {
    /// The given interval and grace with default timings.
    #[must_use]
    pub const fn new(interval: Duration, orphan_grace: Duration) -> Self {
        Self {
            interval,
            orphan_grace,
            drain: Duration::from_mins(1),
            claim_lease: Duration::from_mins(5),
            batch: 32,
        }
    }
}

/// What one pass removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct SweepReport {
    /// Artifacts whose blob was deleted.
    pub purged: u64,
    /// Blobs nothing referred to.
    pub orphans: u64,
}

/// Failure of a sweep pass. The next pass retries what it left.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum SweepError {
    /// The store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The blob store failed.
    #[error(transparent)]
    Blob(#[from] BlobError),
}

/// Purges artifacts and orphan blobs on a timer.
pub struct Sweeper {
    store: Arc<dyn ArtifactStore>,
    blobs: Arc<dyn BlobStore>,
    audit: Arc<dyn PurgeAudit>,
    clock: Arc<dyn Clock>,
    config: SweeperConfig,
}

impl Sweeper {
    /// Builds a sweeper.
    #[must_use]
    pub fn new(
        store: Arc<dyn ArtifactStore>,
        blobs: Arc<dyn BlobStore>,
        audit: Arc<dyn PurgeAudit>,
        clock: Arc<dyn Clock>,
        config: SweeperConfig,
    ) -> Self {
        Self {
            store,
            blobs,
            audit,
            clock,
            config,
        }
    }

    /// Sweeps every interval until `shutdown` fires, which ends a pass between two artifacts and
    /// never between a purge and its audit.
    pub async fn run(&self, shutdown: CancellationToken) {
        while !shutdown.is_cancelled() {
            match self.sweep(&shutdown).await {
                Ok(report) if report != SweepReport::default() => tracing::info!(
                    purged = report.purged,
                    orphans = report.orphans,
                    "dsr swept export artifacts"
                ),
                Ok(_) => {}
                Err(err) => tracing::warn!(error = %err, "dsr artifact sweep failed"),
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(self.config.interval) => {}
            }
        }
    }

    /// Runs one pass: every due artifact, then the orphans.
    ///
    /// # Errors
    /// [`SweepError`] when the store fails, or a blob cannot be listed or deleted; the rest of the
    /// pass ran regardless of a failing blob.
    pub async fn sweep_once(&self) -> Result<SweepReport, SweepError> {
        self.sweep(&CancellationToken::new()).await
    }

    async fn sweep(&self, shutdown: &CancellationToken) -> Result<SweepReport, SweepError> {
        // A failing artifact must not keep the orphan pass from running.
        let purged = self.purge_artifacts(shutdown).await;
        let orphans = self.delete_orphans(shutdown).await?;
        Ok(SweepReport {
            purged: purged?,
            orphans,
        })
    }

    async fn purge_artifacts(&self, shutdown: &CancellationToken) -> Result<u64, SweepError> {
        let mut purged = 0;
        while !shutdown.is_cancelled() {
            let claims = self
                .store
                .claim_purges(
                    self.config.drain,
                    self.config.claim_lease,
                    self.clock.now(),
                    self.config.batch,
                )
                .await?;
            if claims.is_empty() {
                break;
            }
            for claim in claims {
                if shutdown.is_cancelled() {
                    break;
                }
                match self.purge(&claim).await {
                    Ok(true) => purged += 1,
                    Ok(false) => {}
                    // Left claimed: it is retried once the claim runs out.
                    Err(err) => tracing::warn!(
                        job = %claim.job,
                        volume = claim.volume,
                        error = %err,
                        "dsr could not purge an artifact"
                    ),
                }
            }
        }
        Ok(purged)
    }

    async fn purge(&self, claim: &PurgeClaim) -> Result<bool, SweepError> {
        let key = BlobKey::new(claim.blob_key.clone()).map_err(BlobError::from)?;
        self.blobs.delete(&key).await?;
        if !self.store.finish_purge(claim, self.clock.now()).await? {
            return Ok(false);
        }
        ::metrics::counter!(ARTIFACTS_PURGED, "reason" => claim.reason.as_str()).increment(1);
        if claim.reason != PurgeReason::Requested {
            self.audit.purged(claim).await;
        }
        Ok(true)
    }

    async fn delete_orphans(&self, shutdown: &CancellationToken) -> Result<u64, SweepError> {
        let Some(_lock) = self.store.lock_orphans().await? else {
            return Ok(0);
        };
        let Some(cutoff) = time::Duration::try_from(self.config.orphan_grace)
            .ok()
            .and_then(|grace| self.clock.now().checked_sub(grace))
        else {
            return Ok(0);
        };
        let prefix = BlobKey::new("jobs").map_err(BlobError::from)?;
        let mut keys = self
            .blobs
            .list_before(&prefix, cutoff)
            .await?
            .chunks(ORPHAN_BATCH);
        let mut deleted = 0;
        // One entry that cannot be read or deleted must not shield everything listed after it.
        let mut failed: Option<SweepError> = None;
        while let Some(batch) = keys.next().await {
            if shutdown.is_cancelled() {
                break;
            }
            let mut found = Vec::with_capacity(batch.len());
            for key in batch {
                match key {
                    Ok(key) => found.push(String::from(key)),
                    Err(err) => {
                        tracing::warn!(error = %err, "dsr could not list a blob");
                        failed.get_or_insert(BlobError::from(err).into());
                    }
                }
            }
            for key in self.store.unreferenced(&found).await? {
                let key = BlobKey::new(key).map_err(BlobError::from)?;
                match self.blobs.delete(&key).await {
                    Ok(()) => deleted += 1,
                    Err(err) => {
                        tracing::warn!(error = %err, "dsr could not delete an orphan blob");
                        failed.get_or_insert(err.into());
                    }
                }
            }
        }
        failed.map_or(Ok(deleted), Err)
    }
}
