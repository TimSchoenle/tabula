//! The job event outbox of [`MemoryStore`]. Without transactions, a cursor's writes apply at
//! once; [`EndpointCursor::commit`] only releases it.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    EndpointCursor, EndpointId, EventOutbox, OutboxEvent, OutboxPosition, Retry, StoreError,
};
use time::OffsetDateTime;

use super::{MemoryStore, State};

/// A failed delivery waiting for its retry, or given up on when `retry_at` is `None`.
#[derive(Debug)]
pub(super) struct Deferred {
    attempts: u32,
    retry_at: Option<OffsetDateTime>,
    /// Kept for an operator, as the Postgres store keeps it; nothing here reads it.
    #[expect(
        dead_code,
        reason = "recorded like the Postgres store's column, not read back"
    )]
    last_error: String,
}

#[async_trait]
impl EventOutbox for MemoryStore {
    async fn lock_endpoint(
        &self,
        endpoint: &EndpointId,
    ) -> Result<Option<Box<dyn EndpointCursor>>, StoreError> {
        let mut state = self.lock()?;
        if !state.held_endpoints.insert(endpoint.as_str().to_owned()) {
            return Ok(None);
        }
        let last = state.audit.last().map_or(state.audit_swept, |e| e.seq);
        state
            .cursors
            .entry(endpoint.as_str().to_owned())
            .or_insert(last);
        Ok(Some(Box::new(MemoryCursor {
            state: Arc::clone(&self.state),
            endpoint: endpoint.as_str().to_owned(),
        })))
    }

    async fn wait_for_events(&self, timeout: Duration) {
        let _ = tokio::time::timeout(timeout, self.events.notified()).await;
    }
}

struct MemoryCursor {
    state: Arc<Mutex<State>>,
    endpoint: String,
}

impl MemoryCursor {
    fn lock(&self) -> Result<std::sync::MutexGuard<'_, State>, StoreError> {
        self.state
            .lock()
            .map_err(|_| StoreError::Backend("the memory store's lock is poisoned".to_owned()))
    }
}

impl Drop for MemoryCursor {
    fn drop(&mut self) {
        if let Ok(mut state) = self.state.lock() {
            state.held_endpoints.remove(&self.endpoint);
        }
    }
}

#[async_trait]
impl EndpointCursor for MemoryCursor {
    async fn next(&mut self, limit: u32) -> Result<Vec<OutboxEvent>, StoreError> {
        let state = self.lock()?;
        let after = state.cursors.get(&self.endpoint).copied().unwrap_or(0);
        Ok(state
            .audit
            .iter()
            .filter(|e| e.seq > after)
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|e| OutboxEvent {
                position: OutboxPosition { txn: 0, seq: e.seq },
                event: e.clone(),
            })
            .collect())
    }

    async fn advance(&mut self, position: OutboxPosition) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        let cursor = state.cursors.entry(self.endpoint.clone()).or_insert(0);
        *cursor = (*cursor).max(position.seq);
        Ok(())
    }

    async fn defer(
        &mut self,
        seq: u64,
        attempts: u32,
        retry_at: Option<OffsetDateTime>,
        error: &str,
    ) -> Result<(), StoreError> {
        let mut state = self.lock()?;
        if state.audit.iter().any(|e| e.seq == seq) {
            state.retries.insert(
                (self.endpoint.clone(), seq),
                Deferred {
                    attempts: attempts.max(1),
                    retry_at,
                    last_error: error.to_owned(),
                },
            );
        }
        Ok(())
    }

    async fn due(&mut self, now: OffsetDateTime, limit: u32) -> Result<Vec<Retry>, StoreError> {
        let mut state = self.lock()?;
        let swept: Vec<(String, u64)> = state
            .retries
            .keys()
            .filter(|(endpoint, seq)| {
                *endpoint == self.endpoint && !state.audit.iter().any(|e| e.seq == *seq)
            })
            .cloned()
            .collect();
        for key in swept {
            state.retries.remove(&key);
        }
        let mut due: Vec<(OffsetDateTime, Retry)> = state
            .retries
            .iter()
            .filter(|((endpoint, _), d)| {
                *endpoint == self.endpoint && d.retry_at.is_some_and(|at| at <= now)
            })
            .filter_map(|((_, seq), d)| {
                let event = state.audit.iter().find(|e| e.seq == *seq)?.clone();
                Some((
                    d.retry_at?,
                    Retry {
                        event,
                        attempts: d.attempts,
                    },
                ))
            })
            .collect();
        due.sort_by_key(|(at, retry)| (*at, retry.event.seq));
        Ok(due
            .into_iter()
            .take(usize::try_from(limit).unwrap_or(usize::MAX))
            .map(|(_, retry)| retry)
            .collect())
    }

    async fn delivered(&mut self, seq: u64) -> Result<(), StoreError> {
        self.lock()?.retries.remove(&(self.endpoint.clone(), seq));
        Ok(())
    }

    async fn commit(self: Box<Self>) -> Result<(), StoreError> {
        Ok(())
    }
}
