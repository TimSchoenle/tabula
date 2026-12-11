//! Artifacts, download tickets and purges for [`MemoryStore`].

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    ArtifactId, ArtifactStore, BLOB_SWEEPS, Deliverable, DeliveryFormat, DownloadGrant, JobId,
    JobStatus, MintOutcome, NewArtifact, OrphanLock, PurgeClaim, PurgeReason, StoreError, StoreId,
    SubjectRef, TaskPhase, TaskStatus, TenantId, TicketDigest, TicketStore, VolumeDetails,
    VolumeRef, WrappedKey,
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{MemoryStore, State, corrupt, expires};

#[derive(Debug)]
pub(super) struct Artifact {
    pub(super) job: JobId,
    pub(super) volume: u32,
    store: StoreId,
    blob_key: String,
    format: DeliveryFormat,
    wrapped_key: Option<WrappedKey>,
    sha256: String,
    pub(super) bytes: u64,
    pub(super) expires_at: OffsetDateTime,
    max_downloads: u32,
    pub(super) downloads: u32,
    first_download_at: Option<OffsetDateTime>,
    last_download_at: Option<OffsetDateTime>,
    pub(super) purged_at: Option<OffsetDateTime>,
    pub(super) purge_reason: Option<PurgeReason>,
    purge_claim: Option<Uuid>,
    purge_claim_until: Option<OffsetDateTime>,
    blob_deleted_at: Option<OffsetDateTime>,
}

impl Artifact {
    fn available(&self, now: OffsetDateTime) -> bool {
        self.purged_at.is_none() && self.expires_at > now && self.downloads < self.max_downloads
    }
}

#[derive(Debug)]
pub(super) struct StoredTicket {
    artifact: ArtifactId,
    tenant: TenantId,
    subject: String,
    expires_at: OffsetDateTime,
}

impl StoredTicket {
    pub(super) fn is(&self, subject: &SubjectRef) -> bool {
        self.tenant == *subject.tenant() && self.subject == subject.id()
    }
}

impl State {
    /// Records an assemble task's volumes; a volume number a job already holds is an error.
    pub(super) fn insert_artifacts(
        &mut self,
        job: JobId,
        artifacts: &[NewArtifact],
    ) -> Result<(), StoreError> {
        for artifact in artifacts {
            let taken = self.artifacts.contains_key(&artifact.id)
                || self
                    .artifacts
                    .values()
                    .any(|a| a.job == job && a.volume == artifact.volume);
            if taken {
                return Err(StoreError::Backend(format!(
                    "artifact {} or volume {} of job {job} already exists",
                    artifact.id, artifact.volume
                )));
            }
            self.artifacts.insert(
                artifact.id,
                Artifact {
                    job,
                    volume: artifact.volume,
                    store: artifact.store.clone(),
                    blob_key: artifact.blob_key.clone(),
                    format: artifact.format,
                    wrapped_key: Some(artifact.wrapped_key.clone()),
                    sha256: artifact.sha256.clone(),
                    bytes: artifact.bytes,
                    expires_at: artifact.expires_at,
                    max_downloads: artifact.max_downloads,
                    downloads: 0,
                    first_download_at: None,
                    last_download_at: None,
                    purged_at: None,
                    purge_reason: None,
                    purge_claim: None,
                    purge_claim_until: None,
                    blob_deleted_at: None,
                },
            );
        }
        Ok(())
    }

    /// Purges a job's artifacts now and withdraws its delivery: a queued one is cancelled, a
    /// leased one is never retried or requeued. Returns how many artifacts were purged.
    pub(super) fn purge_artifacts(&mut self, job: JobId, now: OffsetDateTime) -> u64 {
        let artifacts = &self.artifacts;
        self.tickets
            .retain(|_, t| artifacts.get(&t.artifact).is_none_or(|a| a.job != job));
        let mut purged = 0;
        for artifact in self
            .artifacts
            .values_mut()
            .filter(|a| a.job == job && a.purged_at.is_none())
        {
            artifact.purged_at = Some(now);
            artifact.purge_reason = Some(PurgeReason::Requested);
            artifact.wrapped_key = None;
            artifact.purge_claim = None;
            artifact.purge_claim_until = None;
            purged += 1;
        }
        for task in self.tasks.values_mut().filter(|t| {
            t.job == job && t.phase == TaskPhase::Deliver && t.status == TaskStatus::Queued
        }) {
            task.status = TaskStatus::Cancelled;
        }
        if let Some(row) = self.jobs.get_mut(&job)
            && row.kind == tabula_core::JobKind::Export
        {
            row.delivery_withdrawn = true;
        }
        purged
    }
}

#[async_trait]
impl TicketStore for MemoryStore {
    async fn mint_ticket(
        &self,
        job: JobId,
        volume: u32,
        subject: &SubjectRef,
        digest: &TicketDigest,
        ttl: Duration,
        now: OffsetDateTime,
    ) -> Result<MintOutcome, StoreError> {
        let expires_at = expires(now, ttl)?;
        let mut state = self.lock()?;
        let owner = state.jobs.get(&job).is_some_and(|j| j.is(subject));
        let found = state
            .artifacts
            .iter()
            .find(|(_, a)| owner && a.job == job && a.volume == volume)
            .map(|(id, a)| (*id, a.available(now)));
        let Some((artifact, available)) = found else {
            return Ok(MintOutcome::NotFound);
        };
        if !available {
            return Ok(MintOutcome::Unavailable);
        }
        state.tickets.retain(|_, t| t.expires_at > now);
        if state.tickets.contains_key(digest.as_str()) {
            return Err(StoreError::Backend("the ticket digest is taken".to_owned()));
        }
        state.tickets.insert(
            digest.as_str().to_owned(),
            StoredTicket {
                artifact,
                tenant: subject.tenant().clone(),
                subject: subject.id().to_owned(),
                expires_at,
            },
        );
        Ok(MintOutcome::Minted)
    }

    async fn redeem_ticket(
        &self,
        digest: &TicketDigest,
        now: OffsetDateTime,
    ) -> Result<Option<DownloadGrant>, StoreError> {
        let mut state = self.lock_at(now)?;
        // Removing is what makes the ticket single-use.
        let Some(ticket) = state.tickets.remove(digest.as_str()) else {
            return Ok(None);
        };
        if ticket.expires_at <= now {
            return Ok(None);
        }
        let subject = SubjectRef::in_tenant(ticket.tenant.clone(), ticket.subject.clone())
            .map_err(corrupt)?;
        let owner = |job: &JobId| state.jobs.get(job).is_some_and(|j| j.is(&subject));
        let usable = state
            .artifacts
            .get(&ticket.artifact)
            .is_some_and(|a| owner(&a.job) && a.available(now));
        if !usable {
            return Ok(None);
        }
        let Some(artifact) = state.artifacts.get_mut(&ticket.artifact) else {
            return Ok(None);
        };
        artifact.downloads += 1;
        artifact.last_download_at = Some(artifact.last_download_at.map_or(now, |at| at.max(now)));
        artifact.first_download_at.get_or_insert(now);
        let wrapped_key = artifact
            .wrapped_key
            .clone()
            .ok_or_else(|| corrupt("an available artifact has no key"))?;
        Ok(Some(DownloadGrant {
            artifact: ticket.artifact,
            job: artifact.job,
            volume: artifact.volume,
            subject,
            store: artifact.store.clone(),
            blob_key: artifact.blob_key.clone(),
            format: artifact.format,
            wrapped_key,
            sha256: artifact.sha256.clone(),
            bytes: artifact.bytes,
        }))
    }

    async fn deliverable(
        &self,
        volume: VolumeRef<'_>,
        now: OffsetDateTime,
    ) -> Result<Option<Deliverable>, StoreError> {
        let state = self.lock()?;
        let owner = state
            .jobs
            .get(&volume.job)
            .is_some_and(|j| j.is(volume.subject));
        let Some((id, artifact)) = state.artifacts.iter().find(|(_, a)| {
            owner && a.job == volume.job && a.volume == volume.volume && a.available(now)
        }) else {
            return Ok(None);
        };
        let wrapped_key = artifact
            .wrapped_key
            .clone()
            .ok_or_else(|| corrupt("an available artifact has no key"))?;
        Ok(Some(Deliverable {
            artifact: *id,
            volume: artifact.volume,
            format: artifact.format,
            wrapped_key,
        }))
    }

    async fn deliverables(
        &self,
        job: JobId,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<Deliverable>, StoreError> {
        let state = self.lock()?;
        if !state.jobs.get(&job).is_some_and(|j| j.is(subject)) {
            return Ok(Vec::new());
        }
        let mut volumes = state
            .artifacts
            .iter()
            .filter(|(_, a)| a.job == job && a.available(now))
            .map(|(id, a)| {
                Ok(Deliverable {
                    artifact: *id,
                    volume: a.volume,
                    format: a.format,
                    wrapped_key: a
                        .wrapped_key
                        .clone()
                        .ok_or_else(|| corrupt("an available artifact has no key"))?,
                })
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        volumes.sort_by_key(|d| d.volume);
        Ok(volumes)
    }

    async fn void_tickets(&self, subject: &SubjectRef) -> Result<(), StoreError> {
        self.lock()?.tickets.retain(|_, t| !t.is(subject));
        Ok(())
    }

    async fn refund_download(&self, artifact: ArtifactId) -> Result<(), StoreError> {
        if let Some(artifact) = self.lock()?.artifacts.get_mut(&artifact)
            && artifact.purged_at.is_none()
            && artifact.downloads > 0
        {
            if artifact.downloads == 1 {
                artifact.first_download_at = None;
            }
            artifact.downloads -= 1;
        }
        Ok(())
    }

    async fn volume_details(
        &self,
        job: JobId,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<VolumeDetails>, StoreError> {
        let state = self.lock()?;
        if !state.jobs.get(&job).is_some_and(|j| j.is(subject)) {
            return Ok(Vec::new());
        }
        let mut volumes: Vec<VolumeDetails> = state
            .artifacts
            .values()
            .filter(|a| a.job == job && a.available(now))
            .map(|a| {
                let mut details = VolumeDetails::new(a.volume, a.format);
                details.bytes = Some(a.bytes);
                details.sha256 = Some(a.sha256.clone());
                details.expires_at = Some(a.expires_at);
                details.downloads_left = Some(a.max_downloads.saturating_sub(a.downloads));
                details
            })
            .collect();
        volumes.sort_by_key(|d| d.volume);
        Ok(volumes)
    }

    async fn purge_volumes(&self, job: JobId, now: OffsetDateTime) -> Result<u64, StoreError> {
        let mut state = self.lock_at(now)?;
        let succeeded = state.jobs.get(&job).is_some_and(|j| {
            j.kind == tabula_core::JobKind::Export && j.status == JobStatus::Succeeded
        });
        Ok(if succeeded {
            state.purge_artifacts(job, now)
        } else {
            0
        })
    }
}

#[async_trait]
impl ArtifactStore for MemoryStore {
    async fn claim_purges(
        &self,
        drain: Duration,
        lease: Duration,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<PurgeClaim>, StoreError> {
        let claim = Uuid::now_v7();
        let until = expires(now, lease)?;
        let drained = time::Duration::try_from(drain)
            .ok()
            .and_then(|d| now.checked_sub(d))
            .ok_or_else(|| corrupt("drain is too long to represent"))?;
        let mut state = self.lock_at(now)?;
        let mut due: Vec<(OffsetDateTime, ArtifactId)> = state
            .artifacts
            .iter()
            .filter(|(_, a)| {
                a.blob_deleted_at.is_none()
                    && a.purge_claim_until.is_none_or(|at| at <= now)
                    && (a.purged_at.is_some()
                        || ((a.expires_at <= now || a.downloads >= a.max_downloads)
                            && a.last_download_at.is_none_or(|at| at <= drained)))
            })
            .map(|(id, a)| (a.expires_at, *id))
            .collect();
        due.sort();
        due.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        let mut claims = Vec::with_capacity(due.len());
        for (_, id) in due {
            let Some(artifact) = state.artifacts.get_mut(&id) else {
                continue;
            };
            artifact.purge_claim = Some(claim);
            artifact.purge_claim_until = Some(until);
            artifact.purged_at.get_or_insert(now);
            artifact.wrapped_key = None;
            let reason = *artifact
                .purge_reason
                .get_or_insert(if artifact.expires_at <= now {
                    PurgeReason::Expired
                } else {
                    PurgeReason::Exhausted
                });
            claims.push(PurgeClaim {
                claim,
                artifact: id,
                job: artifact.job,
                volume: artifact.volume,
                store: artifact.store.clone(),
                blob_key: artifact.blob_key.clone(),
                reason,
            });
        }
        Ok(claims)
    }

    async fn finish_purge(
        &self,
        claim: &PurgeClaim,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        let mut state = self.lock_at(now)?;
        let Some(artifact) = state
            .artifacts
            .get_mut(&claim.artifact)
            .filter(|a| a.purge_claim == Some(claim.claim) && a.blob_deleted_at.is_none())
        else {
            return Ok(false);
        };
        artifact.purged_at.get_or_insert(now);
        artifact.purge_reason.get_or_insert(claim.reason);
        artifact.wrapped_key = None;
        artifact.blob_deleted_at = Some(now);
        artifact.purge_claim = None;
        artifact.purge_claim_until = None;
        Ok(true)
    }

    async fn lock_orphans(&self) -> Result<Option<Box<dyn OrphanLock>>, StoreError> {
        if self.orphans.swap(true, Ordering::SeqCst) {
            return Ok(None);
        }
        Ok(Some(Box::new(MemoryOrphanLock {
            state: Arc::clone(&self.state),
            held: Arc::clone(&self.orphans),
        })))
    }

    async fn prune_jobs(
        &self,
        ended_before: OffsetDateTime,
        limit: u32,
    ) -> Result<u64, StoreError> {
        // Deleting rows changes no audited state: the trail of a pruned job stays as it is.
        let mut state = self.lock()?;
        let holding: std::collections::HashSet<JobId> = state
            .artifacts
            .values()
            .filter(|a| a.blob_deleted_at.is_none())
            .map(|a| a.job)
            .chain(
                state
                    .tasks
                    .values()
                    .filter(|t| {
                        t.phase == TaskPhase::Deliver
                            && matches!(t.status, TaskStatus::Queued | TaskStatus::Leased)
                    })
                    .map(|t| t.job),
            )
            .collect();
        let mut due: Vec<(OffsetDateTime, JobId)> = state
            .jobs
            .iter()
            .filter_map(|(id, job)| {
                let finished = job.finished_at?;
                // A failed erasure keeps its subject frozen until an operator retries it.
                let retryable_erasure =
                    job.kind == tabula_core::JobKind::Erase && job.status == JobStatus::Failed;
                (job.status.is_terminal()
                    && !retryable_erasure
                    && finished < ended_before
                    && job.blob_sweeps >= BLOB_SWEEPS
                    && !holding.contains(id))
                .then_some((finished, *id))
            })
            .collect();
        due.sort();
        due.truncate(usize::try_from(limit).unwrap_or(usize::MAX));
        let pruned: std::collections::HashSet<JobId> = due.into_iter().map(|(_, id)| id).collect();
        state.jobs.retain(|id, _| !pruned.contains(id));
        let tasks: std::collections::HashSet<_> = state
            .tasks
            .iter()
            .filter(|(_, task)| pruned.contains(&task.job))
            .map(|(id, _)| *id)
            .collect();
        state.tasks.retain(|id, _| !tasks.contains(id));
        state.parts.retain(|id, _| !tasks.contains(id));
        let artifacts: std::collections::HashSet<ArtifactId> = state
            .artifacts
            .iter()
            .filter(|(_, a)| pruned.contains(&a.job))
            .map(|(id, _)| *id)
            .collect();
        state.artifacts.retain(|id, _| !artifacts.contains(id));
        state
            .tickets
            .retain(|_, ticket| !artifacts.contains(&ticket.artifact));
        state.exemptions.retain(|id, _| !pruned.contains(id));
        Ok(u64::try_from(pruned.len()).unwrap_or(u64::MAX))
    }
}

/// The orphan sweep's lock; dropping it lets the next sweep in.
struct MemoryOrphanLock {
    state: Arc<std::sync::Mutex<State>>,
    held: Arc<AtomicBool>,
}

impl Drop for MemoryOrphanLock {
    fn drop(&mut self) {
        self.held.store(false, Ordering::SeqCst);
    }
}

#[async_trait]
impl OrphanLock for MemoryOrphanLock {
    async fn unreferenced(
        &mut self,
        store: &StoreId,
        keys: &[String],
        listed_at: OffsetDateTime,
    ) -> Result<Vec<String>, StoreError> {
        let state = self
            .state
            .lock()
            .map_err(|_| StoreError::Backend("the memory store's lock is poisoned".to_owned()))?;
        Ok(keys
            .iter()
            .filter(|key| {
                let in_part = state
                    .parts
                    .values()
                    .any(|p| p.store == *store && p.blob_key == **key);
                let in_artifact = state.artifacts.values().any(|a| {
                    a.store == *store
                        && a.blob_key == **key
                        && a.blob_deleted_at.is_none_or(|at| at >= listed_at)
                });
                let job_running = key.split('/').nth(1).is_some_and(|id| {
                    state.jobs.iter().any(|(job, j)| {
                        job.to_string() == id
                            && matches!(j.status, JobStatus::Queued | JobStatus::Running)
                    })
                });
                !in_part && !in_artifact && !job_running
            })
            .cloned()
            .collect())
    }
}
