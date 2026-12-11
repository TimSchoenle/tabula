//! Artifacts: recording, download tickets, early purge, and what the sweeper needs.

use std::collections::HashMap;
use std::time::Duration;

use async_trait::async_trait;
use sqlx::{Postgres, Transaction};
use tabula_core::{
    ArtifactId, ArtifactStore, BLOB_SWEEPS, Deliverable, DeliveryFormat, DownloadGrant, JobId,
    JobKind, JobStatus, JobStore as _, MintOutcome, NewArtifact, OrphanLock, PurgeClaim,
    PurgeReason, StoreError, StoreId, SubjectRef, TenantId, TicketDigest, TicketStore,
    VolumeDetails, VolumeRef, WrappedKey,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{PgJobStore, abandon, backend, corrupt, expires, to_i64, to_u64};

/// An artifact as a host reports it.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct ArtifactSummary {
    /// The artifact's id.
    pub id: ArtifactId,
    /// The job it belongs to.
    pub job: JobId,
    /// Position among the job's volumes, from 1.
    pub volume: u32,
    /// How it is packaged.
    pub format: DeliveryFormat,
    /// Lowercase hex sha256 of the archive the subject receives.
    pub sha256: String,
    /// Size of the archive the subject receives, in bytes.
    pub bytes: u64,
    /// When it stops being downloadable.
    pub expires_at: OffsetDateTime,
    /// Downloads it still allows.
    pub downloads_left: u32,
    /// When it was first downloaded.
    pub first_download_at: Option<OffsetDateTime>,
    /// When it was purged.
    pub purged_at: Option<OffsetDateTime>,
}

/// What [`PgJobStore::resume_failed_assembly`] changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ResumeReport {
    /// Jobs whose assemble task is queued again.
    pub resumed: u64,
    /// Jobs that can no longer be resumed; they stay failed, with the new error.
    pub expired: u64,
}

struct SummaryRow {
    id: Uuid,
    job_id: Uuid,
    volume: i32,
    format: String,
    sha256: String,
    bytes: i64,
    expires_at: OffsetDateTime,
    downloads_left: i32,
    first_download_at: Option<OffsetDateTime>,
    purged_at: Option<OffsetDateTime>,
}

/// Records an assemble task's volumes.
pub(crate) async fn insert_artifacts(
    tx: &mut Transaction<'_, Postgres>,
    job: Uuid,
    artifacts: &[NewArtifact],
    now: OffsetDateTime,
) -> Result<(), StoreError> {
    for artifact in artifacts {
        sqlx::query!(
            "INSERT INTO tabula.artifacts
                 (id, job_id, volume, blob_key, wrapped_key, key_id, sha256, bytes, created_at,
                  expires_at, max_downloads, tenant_id, store, format)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11,
                     (SELECT tenant_id FROM tabula.jobs WHERE id = $2), $12, $13)",
            artifact.id.as_uuid(),
            job,
            i32::try_from(artifact.volume).map_err(corrupt)?,
            artifact.blob_key,
            artifact.wrapped_key.bytes,
            artifact.wrapped_key.key_id,
            artifact.sha256,
            to_i64(artifact.bytes),
            now,
            artifact.expires_at,
            i32::try_from(artifact.max_downloads).map_err(corrupt)?,
            artifact.store.as_str(),
            artifact.format.as_str(),
        )
        .execute(&mut **tx)
        .await
        .map_err(backend)?;
    }
    Ok(())
}

impl PgJobStore {
    /// The artifacts of each of `jobs`, by volume. A job without any has no entry.
    ///
    /// # Errors
    /// [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn artifacts(
        &self,
        jobs: &[JobId],
    ) -> Result<HashMap<JobId, Vec<ArtifactSummary>>, StoreError> {
        let ids: Vec<Uuid> = jobs.iter().map(JobId::as_uuid).collect();
        let rows = sqlx::query_as!(
            SummaryRow,
            r#"SELECT id, job_id, volume, format, sha256, bytes, expires_at,
                      max_downloads - downloads AS "downloads_left!", first_download_at, purged_at
               FROM tabula.artifacts WHERE job_id = ANY($1) ORDER BY job_id, volume"#,
            &ids,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut by_job: HashMap<JobId, Vec<ArtifactSummary>> = HashMap::new();
        for row in rows {
            let job = JobId::from_uuid(row.job_id);
            by_job.entry(job).or_default().push(ArtifactSummary {
                id: ArtifactId::from_uuid(row.id),
                job,
                volume: u32::try_from(row.volume).map_err(corrupt)?,
                format: DeliveryFormat::parse(&row.format).ok_or_else(|| corrupt(&row.format))?,
                sha256: row.sha256,
                bytes: to_u64(row.bytes),
                expires_at: row.expires_at,
                downloads_left: u32::try_from(row.downloads_left).map_err(corrupt)?,
                first_download_at: row.first_download_at,
                purged_at: row.purged_at,
            });
        }
        Ok(by_job)
    }

    /// [`TicketStore::void_tickets`] in the caller's transaction, so ending the sessions the tickets were
    /// minted from and voiding them commit together.
    ///
    /// # Errors
    /// The database's error.
    pub async fn void_tickets_in<'e, E: sqlx::PgExecutor<'e>>(
        exec: E,
        subject: &SubjectRef,
    ) -> Result<(), sqlx::Error> {
        sqlx::query!(
            "DELETE FROM tabula.download_tickets WHERE tenant_id = $2 AND subject_ref = $1",
            subject.id(),
            subject.tenant().as_str(),
        )
        .execute(exec)
        .await?;
        Ok(())
    }

    /// Purges a job's artifacts now and returns how many were, and withdraws its delivery: a
    /// queued one is cancelled, a leased one is never retried or requeued.
    /// Dropping the wrapped keys makes the blobs unreadable at once; the sweeper deletes the
    /// blobs themselves.
    ///
    /// # Errors
    /// [`StoreError::Backend`].
    pub async fn purge_artifacts(
        &self,
        job: JobId,
        now: OffsetDateTime,
    ) -> Result<u64, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Tickets before artifacts, the order a redemption takes them in. A ticket minted in
        // between is worthless: redeeming checks the artifact.
        sqlx::query!(
            "DELETE FROM tabula.download_tickets t USING tabula.artifacts a
             WHERE a.id = t.artifact_id AND a.job_id = $1",
            job.as_uuid(),
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let purged = sqlx::query!(
            "UPDATE tabula.artifacts
             SET purged_at = $2, purge_reason = 'requested', wrapped_key = NULL,
                 purge_claim = NULL, purge_claim_until = NULL
             WHERE job_id = $1 AND purged_at IS NULL",
            job.as_uuid(),
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?
        .rows_affected();
        // The subject must not be told about an export that can no longer be opened. A queued
        // delivery is cancelled; a leased one loses its lease at its next heartbeat and is never
        // retried or requeued, though a notification it is already sending cannot be recalled.
        // The job row comes last: nothing that holds a job row may wait for a queued task.
        sqlx::query!(
            "UPDATE tabula.tasks SET status = 'cancelled', updated_at = $2
             WHERE job_id = $1 AND phase = 'deliver' AND status = 'queued'",
            job.as_uuid(),
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query!(
            "UPDATE tabula.jobs SET delivery_withdrawn = true, updated_at = $2
             WHERE id = $1 AND kind = 'export' AND NOT delivery_withdrawn",
            job.as_uuid(),
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(purged)
    }

    /// Cancels a job that has not ended, or purges the artifacts of one that has, and returns the
    /// status it was found in with the number of artifacts purged. A job that failed with exactly
    /// `resumable` counts as running: it is cancelled, so it is never resumed.
    ///
    /// # Errors
    /// [`StoreError::JobNotFound`], [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn cancel_or_purge(
        &self,
        job: JobId,
        resumable: &str,
        now: OffsetDateTime,
    ) -> Result<(JobStatus, u64), StoreError> {
        // Before reading the status: a resume that wins this row leaves it running, which the
        // cancel below then sees.
        let mut withdrawn = self.withdraw_resumable(job, resumable, now).await?;
        let before = self.job(job).await?.ok_or(StoreError::JobNotFound(job))?;
        // Cancelling first: a job that succeeds in between is left alone by the cancel and has
        // its artifacts purged, so neither order leaves a downloadable export behind.
        if !before.status.is_terminal() {
            self.cancel_job(job, now).await?;
            // A running job may have failed resumably before the cancel reached it, which then
            // changed nothing; withdrawing again keeps it from being resumed.
            withdrawn += self.withdraw_resumable(job, resumable, now).await?;
        }
        let purged = self.purge_artifacts(job, now).await?;
        let found = if withdrawn > 0 {
            JobStatus::Running
        } else {
            before.status
        };
        Ok((found, purged))
    }

    /// Cancels `job` if it failed with the `resumable` marker; returns whether it did.
    async fn withdraw_resumable(
        &self,
        job: JobId,
        resumable: &str,
        now: OffsetDateTime,
    ) -> Result<u64, StoreError> {
        Ok(sqlx::query!(
            "UPDATE tabula.jobs SET status = 'cancelled', error = NULL, updated_at = $3
             WHERE id = $1 AND kind = 'export' AND status = 'failed' AND error = $2",
            job.as_uuid(),
            resumable,
            now,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?
        .rows_affected())
    }

    /// [`Self::cancel_or_purge`] for every export of `subject`, for a host that erases them.
    /// Returns the number of artifacts purged.
    ///
    /// # Errors
    /// [`StoreError::Backend`] or [`StoreError::Corrupt`].
    pub async fn cancel_or_purge_subject(
        &self,
        subject: &SubjectRef,
        resumable: &str,
        now: OffsetDateTime,
    ) -> Result<u64, StoreError> {
        let jobs = sqlx::query_scalar!(
            "SELECT id FROM tabula.jobs
             WHERE kind = 'export' AND tenant_id = $2 AND subject_ref = $1 ORDER BY id",
            subject.id(),
            subject.tenant().as_str(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut purged = 0;
        for job in jobs {
            let (_, volumes) = self
                .cancel_or_purge(JobId::from_uuid(job), resumable, now)
                .await?;
            purged += volumes;
        }
        Ok(purged)
    }

    /// Queues the assemble task again for jobs that failed with exactly `error`, a host's marker
    /// for "parts ready, no packaging yet". A job whose parts have since been swept, or whose
    /// subject has a newer one or an active export, keeps its failure with `expired_error` instead.
    ///
    /// The task row is reused, never inserted, and changes under the job's lock, so any number of
    /// callers queue it exactly once.
    ///
    /// # Errors
    /// [`StoreError::Backend`].
    pub async fn resume_failed_assembly(
        &self,
        error: &str,
        expired_error: &str,
        now: OffsetDateTime,
    ) -> Result<ResumeReport, StoreError> {
        // Newest first: of a subject's jobs only the newest is resumed.
        let waiting = sqlx::query!(
            "SELECT id, tenant_id, subject_ref FROM tabula.jobs
             WHERE kind = 'export' AND status = 'failed' AND error = $1
             ORDER BY created_at DESC, id DESC",
            error,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let mut report = ResumeReport::default();
        for job in waiting {
            let mut tx = self.pool.begin().await.map_err(backend)?;
            let subject = job.subject_ref.unwrap_or_default();
            // The lock a new export is created under, so the two cannot both become active.
            crate::lock_active(&mut tx, JobKind::Export, &job.tenant_id, &subject).await?;
            let resumed = sqlx::query_scalar!(
                "WITH job AS (
                     SELECT j.id FROM tabula.jobs j
                     WHERE j.id = $1 AND j.status = 'failed' AND j.error = $2
                       AND j.blob_sweeps = 0 AND NOT j.blob_sweep_begun
                       AND NOT EXISTS (
                           SELECT 1 FROM tabula.jobs other
                           WHERE other.kind = 'export' AND other.tenant_id = j.tenant_id
                             AND other.subject_ref = $3 AND other.status IN ('queued', 'running'))
                       AND NOT EXISTS (
                           SELECT 1 FROM tabula.jobs newer
                           WHERE newer.kind = 'export' AND newer.tenant_id = j.tenant_id
                             AND newer.subject_ref = $3
                             AND (newer.created_at, newer.id) > (j.created_at, j.id))
                     FOR UPDATE
                 ), task AS (
                     UPDATE tabula.tasks t
                     SET status = 'queued', attempts = 0, last_error = NULL, available_at = $4,
                         updated_at = $4
                     FROM job
                     WHERE t.job_id = job.id AND t.phase = 'assemble' AND t.status = 'failed'
                     RETURNING t.job_id
                 )
                 UPDATE tabula.jobs j
                 SET status = 'running', error = NULL, finished_at = NULL, updated_at = $4
                 FROM task WHERE j.id = task.job_id
                 RETURNING j.id",
                job.id,
                error,
                subject,
                now,
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?;
            if let Some(id) = resumed {
                crate::notify(&mut tx, id).await?;
                report.resumed += 1;
            } else {
                report.expired += sqlx::query!(
                    "UPDATE tabula.jobs SET error = $3, updated_at = $4
                     WHERE id = $1 AND status = 'failed' AND error = $2",
                    job.id,
                    error,
                    expired_error,
                    now,
                )
                .execute(&mut *tx)
                .await
                .map_err(backend)?
                .rows_affected();
            }
            tx.commit().await.map_err(backend)?;
        }
        Ok(report)
    }
}

/// Holds the advisory lock for as long as its transaction lives.
struct PgOrphanLock {
    tx: Transaction<'static, Postgres>,
}

#[async_trait]
impl OrphanLock for PgOrphanLock {
    async fn unreferenced(
        &mut self,
        store: &StoreId,
        keys: &[String],
        listed_at: OffsetDateTime,
    ) -> Result<Vec<String>, StoreError> {
        sqlx::query_scalar!(
            r#"SELECT k.key AS "key!" FROM unnest($1::text[]) AS k (key)
               WHERE NOT EXISTS (
                     SELECT 1 FROM tabula.parts p WHERE p.blob_key = k.key AND p.store = $3)
                 AND NOT EXISTS (
                     SELECT 1 FROM tabula.artifacts a
                     WHERE a.blob_key = k.key AND a.store = $3
                       AND (a.blob_deleted_at IS NULL OR a.blob_deleted_at >= $2))
                 AND NOT EXISTS (
                     SELECT 1 FROM tabula.jobs j
                     WHERE j.id::text = split_part(k.key, '/', 2)
                       AND j.status IN ('queued', 'running'))"#,
            keys,
            listed_at,
            store.as_str(),
        )
        .fetch_all(&mut *self.tx)
        .await
        .map_err(backend)
    }
}

#[async_trait]
impl TicketStore for PgJobStore {
    async fn mint_ticket(
        &self,
        job: JobId,
        volume: u32,
        subject: &SubjectRef,
        digest: &TicketDigest,
        ttl: Duration,
        now: OffsetDateTime,
    ) -> Result<MintOutcome, StoreError> {
        let Ok(volume) = i32::try_from(volume) else {
            return Ok(MintOutcome::NotFound);
        };
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let artifact = sqlx::query!(
            r#"SELECT a.id,
                      (a.purged_at IS NULL AND a.expires_at > $4 AND a.downloads < a.max_downloads)
                          AS "available!"
               FROM tabula.artifacts a JOIN tabula.jobs j ON j.id = a.job_id
               WHERE a.job_id = $1 AND a.volume = $2 AND j.tenant_id = $5 AND j.subject_ref = $3
               FOR SHARE OF a"#,
            job.as_uuid(),
            volume,
            subject.id(),
            now,
            subject.tenant().as_str(),
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(artifact) = artifact else {
            return abandon(tx, MintOutcome::NotFound).await;
        };
        if !artifact.available {
            return abandon(tx, MintOutcome::Unavailable).await;
        }
        sqlx::query!(
            "DELETE FROM tabula.download_tickets WHERE digest IN (
                 SELECT digest FROM tabula.download_tickets WHERE expires_at <= $1
                 FOR UPDATE SKIP LOCKED
             )",
            now,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        sqlx::query!(
            "INSERT INTO tabula.download_tickets
                 (digest, artifact_id, subject_ref, expires_at, tenant_id)
             VALUES ($1, $2, $3, $4, $5)",
            digest.as_str(),
            artifact.id,
            subject.id(),
            expires(now, ttl)?,
            subject.tenant().as_str(),
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(MintOutcome::Minted)
    }

    async fn redeem_ticket(
        &self,
        digest: &TicketDigest,
        now: OffsetDateTime,
    ) -> Result<Option<DownloadGrant>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        // Deleting is what makes the ticket single-use: of two concurrent redemptions, only one
        // gets the row back.
        let ticket = sqlx::query!(
            "DELETE FROM tabula.download_tickets WHERE digest = $1
             RETURNING artifact_id, tenant_id, subject_ref, expires_at",
            digest.as_str(),
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        let Some(ticket) = ticket else {
            return abandon(tx, None).await;
        };
        let granted = if ticket.expires_at > now {
            // The audit trigger dates the download by this redemption's time, which
            // `last_download_at` (the maximum over all redemptions) is not.
            sqlx::query!(
                "SELECT set_config('tabula.download_at', $1::timestamptz::text, true)",
                now,
            )
            .fetch_one(&mut *tx)
            .await
            .map_err(backend)?;
            sqlx::query!(
                r#"UPDATE tabula.artifacts a
                   SET downloads = a.downloads + 1,
                       -- Never backwards: concurrent redemptions commit in any order.
                       last_download_at = GREATEST(a.last_download_at, $2),
                       first_download_at = COALESCE(a.first_download_at, $2)
                   FROM tabula.jobs j
                   WHERE a.id = $1 AND j.id = a.job_id AND j.tenant_id = $4
                     AND j.subject_ref = $3
                     AND a.purged_at IS NULL AND a.expires_at > $2
                     AND a.downloads < a.max_downloads
                   RETURNING a.id, a.job_id, a.volume, a.store, a.blob_key, a.format,
                             a.wrapped_key AS "wrapped_key!", a.key_id, a.sha256, a.bytes"#,
                ticket.artifact_id,
                now,
                ticket.subject_ref,
                ticket.tenant_id,
            )
            .fetch_optional(&mut *tx)
            .await
            .map_err(backend)?
        } else {
            None
        };
        tx.commit().await.map_err(backend)?;
        granted
            .map(|row| {
                Ok(DownloadGrant {
                    artifact: ArtifactId::from_uuid(row.id),
                    job: JobId::from_uuid(row.job_id),
                    volume: u32::try_from(row.volume).map_err(corrupt)?,
                    subject: SubjectRef::in_tenant(
                        TenantId::new(ticket.tenant_id.clone()).map_err(corrupt)?,
                        ticket.subject_ref.clone(),
                    )
                    .map_err(corrupt)?,
                    store: StoreId::new(row.store).map_err(corrupt)?,
                    blob_key: row.blob_key,
                    format: DeliveryFormat::parse(&row.format)
                        .ok_or_else(|| corrupt(&row.format))?,
                    wrapped_key: WrappedKey {
                        key_id: row.key_id,
                        bytes: row.wrapped_key,
                    },
                    sha256: row.sha256,
                    bytes: to_u64(row.bytes),
                })
            })
            .transpose()
    }

    async fn deliverable(
        &self,
        volume: VolumeRef<'_>,
        now: OffsetDateTime,
    ) -> Result<Option<Deliverable>, StoreError> {
        let Ok(number) = i32::try_from(volume.volume) else {
            return Ok(None);
        };
        let row = sqlx::query!(
            r#"SELECT a.id, a.volume, a.format, a.wrapped_key AS "wrapped_key!", a.key_id
               FROM tabula.artifacts a JOIN tabula.jobs j ON j.id = a.job_id
               WHERE a.job_id = $1 AND a.volume = $2 AND j.tenant_id = $3
                 AND j.subject_ref = $4
                 AND a.purged_at IS NULL AND a.expires_at > $5
                 AND a.downloads < a.max_downloads"#,
            volume.job.as_uuid(),
            number,
            volume.subject.tenant().as_str(),
            volume.subject.id(),
            now,
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(|row| {
            Ok(Deliverable {
                artifact: ArtifactId::from_uuid(row.id),
                volume: u32::try_from(row.volume).map_err(corrupt)?,
                format: DeliveryFormat::parse(&row.format).ok_or_else(|| corrupt(&row.format))?,
                wrapped_key: WrappedKey {
                    key_id: row.key_id,
                    bytes: row.wrapped_key,
                },
            })
        })
        .transpose()
    }

    async fn deliverables(
        &self,
        job: JobId,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<Deliverable>, StoreError> {
        let rows = sqlx::query!(
            r#"SELECT a.id, a.volume, a.format, a.wrapped_key AS "wrapped_key!", a.key_id
               FROM tabula.artifacts a JOIN tabula.jobs j ON j.id = a.job_id
               WHERE a.job_id = $1 AND j.tenant_id = $2 AND j.subject_ref = $3
                 AND a.purged_at IS NULL AND a.expires_at > $4
                 AND a.downloads < a.max_downloads
               ORDER BY a.volume"#,
            job.as_uuid(),
            subject.tenant().as_str(),
            subject.id(),
            now,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                Ok(Deliverable {
                    artifact: ArtifactId::from_uuid(row.id),
                    volume: u32::try_from(row.volume).map_err(corrupt)?,
                    format: DeliveryFormat::parse(&row.format)
                        .ok_or_else(|| corrupt(&row.format))?,
                    wrapped_key: WrappedKey {
                        key_id: row.key_id,
                        bytes: row.wrapped_key,
                    },
                })
            })
            .collect()
    }

    async fn void_tickets(&self, subject: &SubjectRef) -> Result<(), StoreError> {
        Self::void_tickets_in(&self.pool, subject)
            .await
            .map_err(backend)
    }

    async fn refund_download(&self, artifact: ArtifactId) -> Result<(), StoreError> {
        sqlx::query!(
            "UPDATE tabula.artifacts
             SET downloads = downloads - 1,
                 first_download_at = CASE WHEN downloads > 1 THEN first_download_at END
             WHERE id = $1 AND purged_at IS NULL AND downloads > 0",
            artifact.as_uuid(),
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn volume_details(
        &self,
        job: JobId,
        subject: &SubjectRef,
        now: OffsetDateTime,
    ) -> Result<Vec<VolumeDetails>, StoreError> {
        let rows = sqlx::query!(
            r#"SELECT a.volume, a.format, a.bytes, a.sha256, a.expires_at,
                      a.max_downloads - a.downloads AS "downloads_left!"
               FROM tabula.artifacts a JOIN tabula.jobs j ON j.id = a.job_id
               WHERE a.job_id = $1 AND j.tenant_id = $2 AND j.subject_ref = $3
                 AND a.purged_at IS NULL AND a.expires_at > $4
                 AND a.downloads < a.max_downloads
               ORDER BY a.volume"#,
            job.as_uuid(),
            subject.tenant().as_str(),
            subject.id(),
            now,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                let mut details = VolumeDetails::new(
                    u32::try_from(row.volume).map_err(corrupt)?,
                    DeliveryFormat::parse(&row.format).ok_or_else(|| corrupt(&row.format))?,
                );
                details.bytes = Some(u64::try_from(row.bytes).map_err(corrupt)?);
                details.sha256 = Some(row.sha256);
                details.expires_at = Some(row.expires_at);
                details.downloads_left = Some(u32::try_from(row.downloads_left).map_err(corrupt)?);
                Ok(details)
            })
            .collect()
    }

    async fn purge_volumes(&self, job: JobId, now: OffsetDateTime) -> Result<u64, StoreError> {
        // Only a succeeded export has volumes; withdrawing a failed one's delivery would outlive
        // an operator's retry and leave the retried export undelivered.
        let succeeded = self
            .job(job)
            .await?
            .is_some_and(|j| j.kind == JobKind::Export && j.status == JobStatus::Succeeded);
        if !succeeded {
            return Ok(0);
        }
        self.purge_artifacts(job, now).await
    }
}

#[async_trait]
impl ArtifactStore for PgJobStore {
    async fn claim_purges(
        &self,
        drain: Duration,
        lease: Duration,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<PurgeClaim>, StoreError> {
        let claim = Uuid::now_v7();
        let rows = sqlx::query!(
            r#"UPDATE tabula.artifacts a
               SET purge_claim = $1, purge_claim_until = $2,
                   purged_at = COALESCE(a.purged_at, $3), wrapped_key = NULL,
                   purge_reason = COALESCE(a.purge_reason,
                                           CASE WHEN a.expires_at <= $3 THEN 'expired'
                                                ELSE 'exhausted' END)
               WHERE a.id IN (
                   SELECT id FROM tabula.artifacts
                   WHERE blob_deleted_at IS NULL
                     AND (purge_claim_until IS NULL OR purge_claim_until <= $3)
                     AND (purged_at IS NOT NULL
                          OR ((expires_at <= $3 OR downloads >= max_downloads)
                              AND (last_download_at IS NULL OR last_download_at
                                  <= $3::timestamptz - make_interval(secs => $4))))
                   ORDER BY expires_at
                   LIMIT $5
                   FOR UPDATE SKIP LOCKED
               )
               RETURNING a.id, a.job_id, a.volume, a.store, a.blob_key,
                         a.purge_reason AS "reason!""#,
            claim,
            expires(now, lease)?,
            now,
            drain.as_secs_f64(),
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                Ok(PurgeClaim {
                    claim,
                    artifact: ArtifactId::from_uuid(row.id),
                    job: JobId::from_uuid(row.job_id),
                    volume: u32::try_from(row.volume).map_err(corrupt)?,
                    store: StoreId::new(row.store).map_err(corrupt)?,
                    blob_key: row.blob_key,
                    reason: PurgeReason::parse(&row.reason).ok_or_else(|| corrupt(&row.reason))?,
                })
            })
            .collect()
    }

    async fn finish_purge(
        &self,
        claim: &PurgeClaim,
        now: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        let done = sqlx::query!(
            "UPDATE tabula.artifacts
             SET purged_at = COALESCE(purged_at, $3), purge_reason = COALESCE(purge_reason, $4),
                 wrapped_key = NULL, blob_deleted_at = $3, purge_claim = NULL,
                 purge_claim_until = NULL
             WHERE id = $1 AND purge_claim = $2 AND blob_deleted_at IS NULL",
            claim.artifact.as_uuid(),
            claim.claim,
            now,
            claim.reason.as_str(),
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(done.rows_affected() == 1)
    }

    async fn lock_orphans(&self) -> Result<Option<Box<dyn OrphanLock>>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let locked = sqlx::query_scalar!(
            r#"SELECT pg_try_advisory_xact_lock(hashtextextended('tabula.orphans', 0)) AS "locked!""#
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        Ok(locked.then(|| Box::new(PgOrphanLock { tx }) as Box<dyn OrphanLock>))
    }

    async fn prune_jobs(
        &self,
        ended_before: OffsetDateTime,
        limit: u32,
    ) -> Result<u64, StoreError> {
        // Child rows go by ON DELETE CASCADE; `job_events` has no foreign key, so the trail stays.
        // The sweep count is written out so the query matches `jobs_prune_idx`. A failed erasure
        // stays for its retry (its subject is frozen); a pending delivery stays until it settles.
        const _: () = assert!(
            BLOB_SWEEPS == 2,
            "jobs_prune_idx and prune_jobs assume 2 sweeps"
        );
        let done = sqlx::query!(
            "DELETE FROM tabula.jobs WHERE id IN (
                 SELECT j.id FROM tabula.jobs j
                 WHERE j.finished_at IS NOT NULL AND j.blob_sweeps >= 2
                   AND j.finished_at < $1
                   AND j.status IN ('succeeded', 'failed', 'cancelled')
                   AND NOT EXISTS (
                       SELECT 1 FROM tabula.artifacts a
                       WHERE a.job_id = j.id AND a.blob_deleted_at IS NULL)
                   AND NOT (j.kind = 'erase' AND j.status = 'failed')
                   AND NOT EXISTS (
                       SELECT 1 FROM tabula.tasks t
                       WHERE t.job_id = j.id AND t.phase = 'deliver'
                         AND t.status IN ('queued', 'leased'))
                 ORDER BY j.finished_at
                 LIMIT $2
                 FOR UPDATE SKIP LOCKED
             )",
            ended_before,
            i64::from(limit),
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(done.rows_affected())
    }
}
