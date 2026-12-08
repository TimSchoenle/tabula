//! The audit trail, as [`PgJobStore`]'s [`AuditStore`] implementation. The rows themselves are
//! written by triggers (migrations 0024 and 0026), in the transaction of each change they
//! record.

use async_trait::async_trait;
use tabula_core::{
    AuditAction, AuditEvent, AuditStore, JobId, RestrictionId, StoreError, TenantId,
};
use time::OffsetDateTime;

use crate::{PgJobStore, backend, corrupt, to_u64};

struct EventRow {
    seq: i64,
    tenant_id: String,
    at: OffsetDateTime,
    action: String,
    detail: serde_json::Value,
}

impl EventRow {
    fn into_event(self, job: Option<JobId>) -> Result<AuditEvent, StoreError> {
        let tagged = serde_json::Value::Object(serde_json::Map::from_iter([
            ("action".to_owned(), serde_json::Value::String(self.action)),
            ("detail".to_owned(), self.detail),
        ]));
        let action: AuditAction = serde_json::from_value(tagged)
            .map_err(|err| corrupt(format!("audit event {}: {err}", self.seq)))?;
        Ok(AuditEvent {
            seq: to_u64(self.seq),
            job,
            tenant: TenantId::new(self.tenant_id).map_err(corrupt)?,
            at: self.at,
            action,
        })
    }
}

#[async_trait]
impl AuditStore for PgJobStore {
    async fn job_audit(&self, job: JobId) -> Result<Vec<AuditEvent>, StoreError> {
        sqlx::query_as!(
            EventRow,
            "SELECT seq, tenant_id, at, action, detail FROM tabula.job_events
             WHERE job_id = $1 ORDER BY seq",
            job.as_uuid(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|row| row.into_event(Some(job)))
        .collect()
    }

    async fn restriction_audit(
        &self,
        restriction: RestrictionId,
    ) -> Result<Vec<AuditEvent>, StoreError> {
        sqlx::query_as!(
            EventRow,
            "SELECT seq, tenant_id, at, action, detail FROM tabula.job_events
             WHERE job_id IS NULL AND detail->>'restriction' = $1 ORDER BY seq",
            restriction.to_string(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(|row| row.into_event(None))
        .collect()
    }

    async fn sweep_audit(&self, cutoff: OffsetDateTime) -> Result<u64, StoreError> {
        let swept = sqlx::query!("DELETE FROM tabula.job_events WHERE at < $1", cutoff)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(swept.rows_affected())
    }
}
