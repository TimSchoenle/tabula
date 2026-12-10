//! The expiry sweeper: deletes the blobs of artifacts past their use, and blobs nothing refers to.
//!
//! Safe to run in any number of processes: artifacts are claimed one sweeper at a time, and the
//! orphan pass runs under the store's lock.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use futures::StreamExt as _;
use tabula_core::{
    ArtifactStore, BlobError, BlobKey, BlobStore, BlobStores, Clock, OrphanLock, PurgeClaim,
    PurgeReason, StoreError, StoreId,
};
use tokio_util::sync::CancellationToken;

use crate::metrics::{ARTIFACTS_PURGED, JOBS_PRUNED};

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
///
/// With the `serde` feature it reads from configuration: `interval` and `orphan_grace` are
/// required, the rest default to the values [`new`](Self::new) gives them. Call
/// [`validate`](Self::validate) after loading.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct SweeperConfig {
    /// Wait between passes.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub interval: Duration,
    /// Age at which a blob nothing refers to is deleted. At least an hour: a blob is written
    /// before the row that refers to it.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub orphan_grace: Duration,
    /// Wait after the last download of an exhausted or expired artifact, so its reader has opened
    /// the blob. With presigned redirects, at least their lifetime
    /// (`tabula_archive::Delivery::check_drain`).
    #[cfg_attr(
        feature = "serde",
        serde(with = "terrace_scalars::duration", default = "defaults::drain")
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub drain: Duration,
    /// How long a claimed purge may take before another sweeper retries it.
    #[cfg_attr(
        feature = "serde",
        serde(with = "terrace_scalars::duration", default = "defaults::claim_lease")
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub claim_lease: Duration,
    /// Artifacts claimed at once.
    #[cfg_attr(feature = "serde", serde(default = "defaults::batch"))]
    #[cfg_attr(feature = "describe", config(range(min = 1)))]
    pub batch: u32,
    /// Age at which a temporary file from a write that never finished is deleted. Writes still
    /// streaming stay younger than this.
    #[cfg_attr(
        feature = "serde",
        serde(with = "terrace_scalars::duration", default = "defaults::temp_grace")
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub temp_grace: Duration,
    /// Age after its end at which a job's row is deleted, with its tasks, parts, artifacts and
    /// tickets. Unset (the default) keeps every job. A job is only deleted once its blob sweeps
    /// ran and none of its volumes can still be downloaded; its audit trail stays.
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "optional_duration",
            default,
            skip_serializing_if = "Option::is_none"
        )
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub job_retention: Option<Duration>,
}

/// The timings [`SweeperConfig::new`] gives, and configuration falls back to.
mod defaults {
    use std::time::Duration;

    pub(super) const fn drain() -> Duration {
        Duration::from_mins(1)
    }
    pub(super) const fn claim_lease() -> Duration {
        Duration::from_mins(5)
    }
    pub(super) const fn batch() -> u32 {
        32
    }
    pub(super) const fn temp_grace() -> Duration {
        Duration::from_hours(1)
    }
}

/// `terrace_scalars::duration` for an optional duration: absent or `null` is `None`.
#[cfg(feature = "serde")]
mod optional_duration {
    use std::time::Duration;

    use serde::{Deserialize as _, Deserializer, Serializer};

    /// Wraps a duration so it reads with `terrace_scalars::duration`.
    #[derive(serde::Deserialize)]
    struct Text(#[serde(with = "terrace_scalars::duration")] Duration);

    #[expect(
        clippy::ref_option,
        reason = "serde's `with` passes the field by reference"
    )]
    pub(super) fn serialize<S: Serializer>(
        value: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(duration) => terrace_scalars::duration::serialize(duration, serializer),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        Ok(Option::<Text>::deserialize(deserializer)?.map(|Text(duration)| duration))
    }
}

/// The shortest [`SweeperConfig::orphan_grace`]: a blob is written before the row that refers to
/// it, so a younger unreferenced blob may still be in the middle of a write.
pub const MIN_ORPHAN_GRACE: Duration = Duration::from_hours(1);

/// Error returned for [`SweeperConfig`] timings that cannot work.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidSweeperConfig {
    /// A value that must be positive is zero.
    #[error("{0} must be greater than zero")]
    Zero(&'static str),
    /// Unreferenced blobs would be deleted while their write may still run.
    #[error("orphan_grace ({0:?}) must be at least {MIN_ORPHAN_GRACE:?}")]
    OrphanGrace(Duration),
}

impl SweeperConfig {
    /// The given interval and grace with default timings.
    #[must_use]
    pub const fn new(interval: Duration, orphan_grace: Duration) -> Self {
        Self {
            interval,
            orphan_grace,
            drain: defaults::drain(),
            claim_lease: defaults::claim_lease(),
            batch: defaults::batch(),
            temp_grace: defaults::temp_grace(),
            job_retention: None,
        }
    }

    /// The same timings, deleting each job `retention` after it ended (see
    /// [`job_retention`](Self::job_retention)).
    #[must_use]
    pub const fn with_job_retention(mut self, retention: Duration) -> Self {
        self.job_retention = Some(retention);
        self
    }

    /// Checks the timings. Nothing calls it implicitly: a host that loads the settings calls it
    /// once after loading.
    ///
    /// # Errors
    /// [`InvalidSweeperConfig::Zero`] for a zero `interval`, `claim_lease`, `temp_grace`,
    /// `batch` or `job_retention`; [`InvalidSweeperConfig::OrphanGrace`] for an `orphan_grace` below
    /// [`MIN_ORPHAN_GRACE`].
    pub fn validate(&self) -> Result<(), InvalidSweeperConfig> {
        for (name, zero) in [
            ("interval", self.interval.is_zero()),
            ("claim_lease", self.claim_lease.is_zero()),
            ("temp_grace", self.temp_grace.is_zero()),
            ("batch", self.batch == 0),
            (
                "job_retention",
                self.job_retention.is_some_and(|r| r.is_zero()),
            ),
        ] {
            if zero {
                return Err(InvalidSweeperConfig::Zero(name));
            }
        }
        if self.orphan_grace < MIN_ORPHAN_GRACE {
            return Err(InvalidSweeperConfig::OrphanGrace(self.orphan_grace));
        }
        Ok(())
    }
}

/// What one pass removed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SweepReport {
    /// Artifacts whose blob was deleted.
    pub purged: u64,
    /// Blobs nothing referred to.
    pub orphans: u64,
    /// Jobs deleted after their [`job_retention`](SweeperConfig::job_retention).
    pub jobs_pruned: u64,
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
    blobs: BlobStores,
    audit: Arc<dyn PurgeAudit>,
    clock: Arc<dyn Clock>,
    config: SweeperConfig,
}

impl Sweeper {
    /// Builds a sweeper over the same stores the workers write to: one store (an `Arc` of any
    /// [`BlobStore`]) or several ([`BlobStores`]). Each artifact is purged in its recorded store,
    /// and every store is swept for orphans.
    #[must_use]
    pub fn new(
        store: Arc<dyn ArtifactStore>,
        blobs: impl Into<BlobStores>,
        audit: Arc<dyn PurgeAudit>,
        clock: Arc<dyn Clock>,
        config: SweeperConfig,
    ) -> Self {
        Self {
            store,
            blobs: blobs.into(),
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
                    jobs_pruned = report.jobs_pruned,
                    "tabula swept export artifacts"
                ),
                Ok(_) => {}
                Err(err) => tracing::warn!(error = %err, "tabula artifact sweep failed"),
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(self.config.interval) => {}
            }
        }
    }

    /// Runs one pass: every due artifact, then the orphans, then leftover temporary files, then
    /// the jobs past their retention.
    ///
    /// # Errors
    /// [`SweepError`] when the store fails, or a blob cannot be listed or deleted: the first
    /// failure, returned after the rest of the pass ran.
    pub async fn sweep_once(&self) -> Result<SweepReport, SweepError> {
        self.sweep(&CancellationToken::new()).await
    }

    async fn sweep(&self, shutdown: &CancellationToken) -> Result<SweepReport, SweepError> {
        // A failing artifact must not keep the orphan pass from running, nor either of them the
        // temporary files.
        let purged = self.purge_artifacts(shutdown).await;
        let orphans = self.delete_orphans(shutdown).await;
        let temps = self.blobs.sweep_temporaries(self.config.temp_grace).await;
        let jobs = self.prune_jobs(shutdown).await;
        let (purged, purge_error) = purged;
        let orphans = orphans?;
        if let Some(err) = purge_error {
            return Err(err);
        }
        temps?;
        Ok(SweepReport {
            purged,
            orphans,
            jobs_pruned: jobs?,
        })
    }

    /// Deletes the jobs that ended more than `job_retention` ago, a batch at a time. Runs after
    /// the purges, so a job whose last volume was just purged goes in the same pass.
    async fn prune_jobs(&self, shutdown: &CancellationToken) -> Result<u64, SweepError> {
        let Some(retention) = self.config.job_retention else {
            return Ok(0);
        };
        let Some(cutoff) = time::Duration::try_from(retention)
            .ok()
            .and_then(|retention| self.clock.now().checked_sub(retention))
        else {
            return Ok(0);
        };
        let mut pruned = 0;
        while !shutdown.is_cancelled() {
            let batch = self.store.prune_jobs(cutoff, self.config.batch).await?;
            pruned += batch;
            // Counted per batch, so a later failing batch does not lose the earlier ones.
            if batch > 0 {
                crate::metrics::counter!(JOBS_PRUNED).increment(batch);
            }
            if batch < u64::from(self.config.batch) {
                break;
            }
        }
        Ok(pruned)
    }

    /// Purges every due artifact once at most: one that fails is left claimed for a later pass,
    /// so a failure that outlives its claim cannot keep the pass from ending. Returns the count
    /// and the first failure.
    async fn purge_artifacts(&self, shutdown: &CancellationToken) -> (u64, Option<SweepError>) {
        let mut purged = 0;
        let mut first_error = None;
        let mut failed = HashSet::new();
        while !shutdown.is_cancelled() {
            let claims = self
                .store
                .claim_purges(
                    self.config.drain,
                    self.config.claim_lease,
                    self.clock.now(),
                    self.config.batch,
                )
                .await;
            let claims = match claims {
                Ok(claims) => claims,
                Err(err) => {
                    first_error.get_or_insert(err.into());
                    break;
                }
            };
            let fresh: Vec<PurgeClaim> = claims
                .into_iter()
                .filter(|claim| !failed.contains(&claim.artifact))
                .collect();
            // Only artifacts that already failed in this pass came back: their claims ran out
            // while they failed. They wait for the next pass.
            if fresh.is_empty() {
                break;
            }
            for claim in fresh {
                if shutdown.is_cancelled() {
                    break;
                }
                match self.purge(&claim).await {
                    Ok(true) => purged += 1,
                    Ok(false) => {}
                    // Left claimed: it is retried once the claim runs out.
                    Err(err) => {
                        tracing::warn!(
                            job = %claim.job,
                            volume = claim.volume,
                            error = %err,
                            "tabula could not purge an artifact"
                        );
                        failed.insert(claim.artifact);
                        first_error.get_or_insert(err);
                    }
                }
            }
        }
        (purged, first_error)
    }

    async fn purge(&self, claim: &PurgeClaim) -> Result<bool, SweepError> {
        let key = BlobKey::new(claim.blob_key.clone()).map_err(BlobError::from)?;
        self.blobs.get(&claim.store)?.delete(&key).await?;
        if !self.store.finish_purge(claim, self.clock.now()).await? {
            return Ok(false);
        }
        crate::metrics::counter!(ARTIFACTS_PURGED, "reason" => claim.reason.as_str()).increment(1);
        if claim.reason != PurgeReason::Requested {
            self.audit.purged(claim).await;
        }
        Ok(true)
    }

    async fn delete_orphans(&self, shutdown: &CancellationToken) -> Result<u64, SweepError> {
        let Some(mut lock) = self.store.lock_orphans().await? else {
            return Ok(0);
        };
        let listed_at = self.clock.now();
        let Some(cutoff) = time::Duration::try_from(self.config.orphan_grace)
            .ok()
            .and_then(|grace| self.clock.now().checked_sub(grace))
        else {
            return Ok(0);
        };
        let prefix = BlobKey::new("jobs").map_err(BlobError::from)?;
        let mut deleted = 0;
        // One store, or one entry, that cannot be read or deleted must not shield the rest.
        let mut failed: Option<SweepError> = None;
        for (id, blobs) in self.blobs.iter() {
            if shutdown.is_cancelled() {
                break;
            }
            let pass = Orphans {
                id,
                blobs,
                prefix: &prefix,
                cutoff,
                listed_at,
            };
            match pass.delete(lock.as_mut(), shutdown, &mut failed).await {
                Ok(count) => deleted += count,
                Err(err) => {
                    failed.get_or_insert(err);
                }
            }
        }
        failed.map_or(Ok(deleted), Err)
    }
}

/// The orphan pass over one store.
struct Orphans<'a> {
    id: &'a StoreId,
    blobs: &'a dyn BlobStore,
    prefix: &'a BlobKey,
    cutoff: time::OffsetDateTime,
    listed_at: time::OffsetDateTime,
}

impl Orphans<'_> {
    /// Deletes what this store lists that nothing refers to. A listing or delete failure is kept
    /// in `failed` and the pass goes on; a store failure ends it.
    async fn delete(
        &self,
        lock: &mut dyn OrphanLock,
        shutdown: &CancellationToken,
        failed: &mut Option<SweepError>,
    ) -> Result<u64, SweepError> {
        let mut keys = self
            .blobs
            .list_before(self.prefix, self.cutoff)
            .await?
            .chunks(ORPHAN_BATCH);
        let mut deleted = 0;
        while let Some(batch) = keys.next().await {
            if shutdown.is_cancelled() {
                break;
            }
            let mut found = Vec::with_capacity(batch.len());
            for key in batch {
                match key {
                    Ok(key) => found.push(String::from(key)),
                    Err(err) => {
                        tracing::warn!(store = %self.id, error = %err, "tabula could not list a blob");
                        failed.get_or_insert(BlobError::from(err).into());
                    }
                }
            }
            for key in lock.unreferenced(self.id, &found, self.listed_at).await? {
                let key = BlobKey::new(key).map_err(BlobError::from)?;
                match self.blobs.delete(&key).await {
                    Ok(()) => deleted += 1,
                    Err(err) => {
                        tracing::warn!(store = %self.id, error = %err, "tabula could not delete an orphan blob");
                        failed.get_or_insert(err.into());
                    }
                }
            }
        }
        Ok(deleted)
    }
}
