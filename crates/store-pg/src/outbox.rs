//! The job event outbox, as [`PgJobStore`]'s [`EventOutbox`] implementation (migration 0025).
//!
//! A cursor holds a transaction with an advisory lock on its endpoint, so two dispatchers never
//! deliver for the same endpoint at once; what it records commits with
//! [`EndpointCursor::commit`].

use std::time::Duration;

use async_trait::async_trait;
use sqlx::postgres::{PgListener, PgPoolOptions};
use sqlx::{Postgres, Transaction};
use tabula_core::{
    AuditAction, AuditEvent, EndpointCursor, EndpointId, EventOutbox, JobId, OutboxEvent,
    OutboxPosition, Retry, StoreError, TenantId,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{PgJobStore, backend, corrupt, to_i64, to_u64};

/// The channel the `job_events` trigger notifies on each insert.
pub const EVENTS_CHANNEL: &str = "tabula_events";

struct EventRow {
    seq: i64,
    txn: i64,
    tenant_id: String,
    job_id: Option<Uuid>,
    at: OffsetDateTime,
    action: String,
    detail: serde_json::Value,
}

fn audit_event(
    seq: i64,
    tenant_id: String,
    job_id: Option<Uuid>,
    at: OffsetDateTime,
    action: String,
    detail: serde_json::Value,
) -> Result<AuditEvent, StoreError> {
    let tagged = serde_json::Value::Object(serde_json::Map::from_iter([
        ("action".to_owned(), serde_json::Value::String(action)),
        ("detail".to_owned(), detail),
    ]));
    let action: AuditAction = serde_json::from_value(tagged)
        .map_err(|err| corrupt(format!("audit event {seq}: {err}")))?;
    Ok(AuditEvent {
        seq: to_u64(seq),
        job: job_id.map(JobId::from_uuid),
        tenant: TenantId::new(tenant_id).map_err(corrupt)?,
        at,
        action,
    })
}

#[async_trait]
impl EventOutbox for PgJobStore {
    async fn lock_endpoint(
        &self,
        endpoint: &EndpointId,
    ) -> Result<Option<Box<dyn EndpointCursor>>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let locked = sqlx::query_scalar!(
            r#"SELECT pg_try_advisory_xact_lock(hashtextextended('tabula.events/' || $1, 0))
                   AS "locked!""#,
            endpoint.as_str(),
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        if !locked {
            return Ok(None);
        }
        // A new consumer starts past every event already final: no transaction older than the
        // oldest running one can still write one, and the largest `seq` covers the rest of
        // those transactions' events.
        sqlx::query!(
            "INSERT INTO tabula.event_cursors (endpoint, txn, seq)
             VALUES ($1, pg_snapshot_xmin(pg_current_snapshot())::text::bigint - 1,
                     9223372036854775807)
             ON CONFLICT (endpoint) DO NOTHING",
            endpoint.as_str(),
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        Ok(Some(Box::new(PgEndpointCursor {
            tx,
            endpoint: endpoint.as_str().to_owned(),
        })))
    }

    async fn wait_for_events(&self, timeout: Duration) {
        let deadline = tokio::time::Instant::now() + timeout;
        // A second concurrent waiter on the same store sleeps instead of queueing on the lock.
        let Ok(mut guard) = self.events_listener.try_lock() else {
            tokio::time::sleep_until(deadline).await;
            return;
        };
        if guard.is_none() {
            let setup = async {
                // Its own connection, outside the work pool: a listener holds its connection for
                // good, and with `wait_for_work`'s it could take every connection of a small pool.
                let own = PgPoolOptions::new()
                    .max_connections(1)
                    .max_lifetime(None)
                    .idle_timeout(None)
                    .connect_lazy_with((*self.pool.connect_options()).clone());
                let mut listener = PgListener::connect_with(&own).await?;
                listener.listen(EVENTS_CHANNEL).await?;
                Ok::<_, sqlx::Error>(listener)
            };
            if let Ok(Ok(listener)) = tokio::time::timeout_at(deadline, setup).await {
                *guard = Some(listener);
            }
        }
        if let Some(listener) = guard.as_mut() {
            match tokio::time::timeout_at(deadline, listener.recv()).await {
                Ok(Ok(_)) | Err(_) => return,
                // Reconnected next time; sleeping out the timeout avoids a busy loop.
                Ok(Err(_)) => *guard = None,
            }
        }
        tokio::time::sleep_until(deadline).await;
    }
}

struct PgEndpointCursor {
    tx: Transaction<'static, Postgres>,
    endpoint: String,
}

#[async_trait]
impl EndpointCursor for PgEndpointCursor {
    async fn next(&mut self, limit: u32) -> Result<Vec<OutboxEvent>, StoreError> {
        let rows = sqlx::query_as!(
            EventRow,
            "SELECT e.seq, e.txn, e.tenant_id, e.job_id, e.at, e.action, e.detail
             FROM tabula.job_events e, tabula.event_cursors c
             WHERE c.endpoint = $1 AND (e.txn, e.seq) > (c.txn, c.seq)
               AND e.txn < pg_snapshot_xmin(pg_current_snapshot())::text::bigint
             ORDER BY e.txn, e.seq
             LIMIT $2",
            self.endpoint,
            i64::from(limit),
        )
        .fetch_all(&mut *self.tx)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                let position = OutboxPosition {
                    txn: to_u64(row.txn),
                    seq: to_u64(row.seq),
                };
                let event = audit_event(
                    row.seq,
                    row.tenant_id,
                    row.job_id,
                    row.at,
                    row.action,
                    row.detail,
                )?;
                Ok(OutboxEvent { position, event })
            })
            .collect()
    }

    async fn advance(&mut self, position: OutboxPosition) -> Result<(), StoreError> {
        sqlx::query!(
            "UPDATE tabula.event_cursors SET txn = $2, seq = $3
             WHERE endpoint = $1 AND (txn, seq) < ($2, $3)",
            self.endpoint,
            to_i64(position.txn),
            to_i64(position.seq),
        )
        .execute(&mut *self.tx)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn defer(
        &mut self,
        seq: u64,
        attempts: u32,
        retry_at: Option<OffsetDateTime>,
        error: &str,
    ) -> Result<(), StoreError> {
        let attempts = i32::try_from(attempts.max(1)).unwrap_or(i32::MAX);
        // An event swept meanwhile has nothing left to deliver.
        sqlx::query!(
            "INSERT INTO tabula.event_retries (endpoint, seq, attempts, retry_at, last_error)
             SELECT $1, e.seq, $3, $4, $5 FROM tabula.job_events e WHERE e.seq = $2
             ON CONFLICT (endpoint, seq) DO UPDATE
             SET attempts = EXCLUDED.attempts, retry_at = EXCLUDED.retry_at,
                 last_error = EXCLUDED.last_error",
            self.endpoint,
            to_i64(seq),
            attempts,
            retry_at,
            error,
        )
        .execute(&mut *self.tx)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn due(&mut self, now: OffsetDateTime, limit: u32) -> Result<Vec<Retry>, StoreError> {
        let rows = sqlx::query!(
            "SELECT r.attempts, e.seq, e.tenant_id, e.job_id, e.at, e.action, e.detail
             FROM tabula.event_retries r JOIN tabula.job_events e ON e.seq = r.seq
             WHERE r.endpoint = $1 AND r.retry_at <= $2
             ORDER BY r.retry_at, r.seq
             LIMIT $3",
            self.endpoint,
            now,
            i64::from(limit),
        )
        .fetch_all(&mut *self.tx)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                Ok(Retry {
                    event: audit_event(
                        row.seq,
                        row.tenant_id,
                        row.job_id,
                        row.at,
                        row.action,
                        row.detail,
                    )?,
                    attempts: u32::try_from(row.attempts).unwrap_or(0),
                })
            })
            .collect()
    }

    async fn delivered(&mut self, seq: u64) -> Result<(), StoreError> {
        sqlx::query!(
            "DELETE FROM tabula.event_retries WHERE endpoint = $1 AND seq = $2",
            self.endpoint,
            to_i64(seq),
        )
        .execute(&mut *self.tx)
        .await
        .map_err(backend)?;
        Ok(())
    }

    async fn commit(self: Box<Self>) -> Result<(), StoreError> {
        self.tx.commit().await.map_err(backend)
    }
}
