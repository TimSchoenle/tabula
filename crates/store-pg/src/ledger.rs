//! The erasure ledger and response deadlines, for [`PgJobStore`]'s [`tabula_core::JobStore`]
//! implementation.

use tabula_core::{
    DeadlineExtension, ExtendOutcome, ExtensionReason, JobId, JobKind, JobRecord, JobStatus,
    LedgerEntry, StoreError, StoreTx, SubjectDigest, TenantId, check_extension,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{PgJobStore, abandon, backend, corrupt, to_u64};

/// A `tabula.jobs` row as [`JobRecord`] needs it.
pub(crate) struct JobRow {
    pub id: Uuid,
    pub kind: String,
    pub tenant_id: String,
    pub subject_ref: Option<String>,
    pub status: String,
    pub error: Option<String>,
    pub tasks_total: i64,
    pub tasks_done: i64,
    pub deadline: Option<OffsetDateTime>,
    pub original_deadline: Option<OffsetDateTime>,
    pub deadline_extended_at: Option<OffsetDateTime>,
    pub extension_reason: Option<String>,
}

impl JobRow {
    pub(crate) fn into_record(self) -> Result<JobRecord, StoreError> {
        let extension = match (
            self.original_deadline,
            self.deadline_extended_at,
            self.extension_reason,
        ) {
            (Some(original_deadline), Some(extended_at), Some(reason)) => Some(DeadlineExtension {
                original_deadline,
                extended_at,
                reason: ExtensionReason::new(reason).map_err(corrupt)?,
            }),
            (None, None, None) => None,
            _ => return Err(corrupt("a job's deadline extension is incomplete")),
        };
        Ok(JobRecord {
            id: JobId::from_uuid(self.id),
            kind: JobKind::parse(&self.kind).ok_or_else(|| corrupt(&self.kind))?,
            subject: crate::subject_of(self.tenant_id, self.subject_ref)?,
            status: JobStatus::parse(&self.status).ok_or_else(|| corrupt(&self.status))?,
            error: self.error,
            tasks_total: to_u64(self.tasks_total),
            tasks_done: to_u64(self.tasks_done),
            deadline: self.deadline,
            extension,
        })
    }
}

impl PgJobStore {
    pub(crate) async fn job_record(&self, job: JobId) -> Result<Option<JobRecord>, StoreError> {
        sqlx::query_as!(
            JobRow,
            "SELECT id, kind, tenant_id, subject_ref, status, error, tasks_total, tasks_done,
                    deadline, original_deadline, deadline_extended_at, extension_reason
             FROM tabula.jobs WHERE id = $1",
            job.as_uuid(),
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?
        .map(JobRow::into_record)
        .transpose()
    }

    pub(crate) async fn due(
        &self,
        before: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<JobRecord>, StoreError> {
        sqlx::query_as!(
            JobRow,
            r#"SELECT id, kind, tenant_id, subject_ref, status, error, tasks_total, tasks_done,
                    deadline, original_deadline, deadline_extended_at, extension_reason
             FROM tabula.jobs
             WHERE deadline IS NOT NULL AND status IN ('queued', 'running') AND deadline < $1
             ORDER BY deadline, id
             LIMIT $2"#,
            before,
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(JobRow::into_record)
        .collect()
    }

    pub(crate) async fn extend(
        &self,
        job: JobId,
        until: OffsetDateTime,
        reason: &ExtensionReason,
        now: OffsetDateTime,
    ) -> Result<ExtendOutcome, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let Some(row) = sqlx::query!(
            "SELECT status, deadline, deadline_extended_at FROM tabula.jobs
             WHERE id = $1 FOR UPDATE",
            job.as_uuid(),
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?
        else {
            return abandon(tx, ExtendOutcome::NotFound).await;
        };
        let status = JobStatus::parse(&row.status).ok_or_else(|| corrupt(&row.status))?;
        if !matches!(status, JobStatus::Queued | JobStatus::Running) {
            return abandon(tx, ExtendOutcome::Ended).await;
        }
        if let Err(refused) =
            check_extension(row.deadline, row.deadline_extended_at.is_some(), until, now)
        {
            return abandon(tx, refused).await;
        }
        sqlx::query!(
            "UPDATE tabula.jobs
             SET original_deadline = deadline, deadline = $2, deadline_extended_at = $3,
                 extension_reason = $4, updated_at = $3
             WHERE id = $1",
            job.as_uuid(),
            until,
            now,
            reason.as_str(),
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        // The queue orders by deadline, so the job's tasks move with it. Only after the job row
        // is released: a claim holds a queued task while it waits for the job row, and waiting
        // for that task while holding the job would deadlock (see the lock order in `lib.rs`).
        // The tasks copy the job's deadline as it is now, so a crash before this leaves them
        // ordered by the earlier deadline, which only schedules them sooner.
        sqlx::query!(
            "UPDATE tabula.tasks t SET deadline = j.deadline
             FROM tabula.jobs j
             WHERE j.id = $1 AND t.job_id = j.id AND t.deadline IS DISTINCT FROM j.deadline",
            job.as_uuid(),
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(ExtendOutcome::Extended)
    }

    pub(crate) async fn record_ledger(
        &self,
        tx: &mut dyn StoreTx,
        entry: &LedgerEntry,
    ) -> Result<(), StoreError> {
        let tx = self.own_tx(tx)?;
        sqlx::query!(
            "INSERT INTO tabula.erasure_ledger (tenant_id, subject_digest, job_id, erased_at)
             VALUES ($1, $2, $3, $4)
             ON CONFLICT (tenant_id, subject_digest) DO NOTHING",
            entry.tenant.as_str(),
            entry.digest.as_str(),
            entry.job.as_uuid(),
            entry.erased_at,
        )
        .execute(&mut *tx.tx)
        .await
        .map_err(backend)?;
        Ok(())
    }

    pub(crate) async fn ledger_page(
        &self,
        after: Option<&LedgerEntry>,
        limit: u32,
    ) -> Result<Vec<LedgerEntry>, StoreError> {
        let (at, tenant, digest) = match after {
            Some(e) => (
                Some(e.erased_at),
                Some(e.tenant.as_str()),
                Some(e.digest.as_str()),
            ),
            None => (None, None, None),
        };
        let rows = sqlx::query!(
            "SELECT tenant_id, subject_digest, job_id, erased_at FROM tabula.erasure_ledger
             WHERE $1::timestamptz IS NULL
                OR (erased_at, tenant_id, subject_digest) > ($1, $2::text, $3::text)
             ORDER BY erased_at, tenant_id, subject_digest
             LIMIT $4",
            at,
            tenant,
            digest,
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|r| {
                Ok(LedgerEntry {
                    tenant: TenantId::new(r.tenant_id).map_err(corrupt)?,
                    digest: SubjectDigest::parse(r.subject_digest).map_err(corrupt)?,
                    job: JobId::from_uuid(r.job_id),
                    erased_at: r.erased_at,
                })
            })
            .collect()
    }

    pub(crate) async fn sweep_ledger(&self, cutoff: OffsetDateTime) -> Result<u64, StoreError> {
        Ok(sqlx::query!(
            "DELETE FROM tabula.erasure_ledger WHERE erased_at < $1",
            cutoff
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?
        .rows_affected())
    }
}
