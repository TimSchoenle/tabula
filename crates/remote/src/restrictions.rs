//! A local copy of the processing restrictions of the tenants a credential may watch, kept
//! current through `WatchRestrictions`.

use std::collections::HashMap;
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use futures::StreamExt as _;
use tabula_core::{Purpose, SubjectRef};
use tabula_proto::task::v1 as pb;
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use crate::client::TaskClient;
use crate::convert;

/// Why [`Restrictions::is_restricted`] cannot answer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RestrictionsError {
    /// The first snapshot has not arrived yet.
    #[error("the restriction snapshot has not arrived yet")]
    NotSynced,
    /// The stream has been down longer than the allowed staleness; the copy may miss changes.
    #[error("the restriction stream has been down for {0:?}")]
    Stale(Duration),
}

#[derive(Clone, Debug, Hash, PartialEq, Eq)]
struct Key {
    tenant: String,
    subject: String,
    purpose: String,
}

#[derive(Default)]
struct State {
    /// Every restriction seen, by id: the latest version of each.
    by_id: HashMap<String, (Key, Option<OffsetDateTime>)>,
    /// Active restrictions per key, by id, so two restrictions on one key lift separately.
    active: HashMap<Key, Vec<(String, Option<OffsetDateTime>)>>,
    cursor: Option<String>,
    synced: bool,
    /// When the stream last went down; `None` while it is up.
    down_since: Option<Instant>,
}

impl State {
    fn apply(&mut self, r: &pb::Restriction) {
        let key = Key {
            tenant: r.tenant.clone(),
            subject: r.subject_id.clone(),
            purpose: r.purpose.clone(),
        };
        let lifted = convert::timestamp(r.lifted_at.as_ref());
        if let Some((old, _)) = self.by_id.remove(&r.id)
            && let Some(list) = self.active.get_mut(&old)
        {
            list.retain(|(id, _)| id != &r.id);
            if list.is_empty() {
                self.active.remove(&old);
            }
        }
        self.by_id.insert(r.id.clone(), (key.clone(), lifted));
        self.active
            .entry(key)
            .or_default()
            .push((r.id.clone(), lifted));
    }

    fn restricted(&self, key: &Key, now: OffsetDateTime) -> bool {
        self.active.get(key).is_some_and(|list| {
            list.iter()
                .any(|(_, lifted)| lifted.is_none_or(|at| at > now))
        })
    }
}

/// The local copy. Cheap to clone; every clone reads the same state.
#[derive(Clone)]
pub struct Restrictions {
    state: Arc<RwLock<State>>,
    max_stale: Duration,
}

impl std::fmt::Debug for Restrictions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Restrictions")
            .field("max_stale", &self.max_stale)
            .finish_non_exhaustive()
    }
}

impl Restrictions {
    /// Starts watching through `client` until `shutdown` fires. Answers are refused until the
    /// first snapshot arrived, and while the stream has been down longer than `max_stale`.
    ///
    /// Must be called from within a Tokio runtime: the watch runs as a task of its own, and
    /// reconnects with backoff from the last cursor it saw.
    #[must_use]
    pub fn watch(client: TaskClient, max_stale: Duration, shutdown: CancellationToken) -> Self {
        let restrictions = Self {
            state: Arc::new(RwLock::new(State::default())),
            max_stale,
        };
        tokio::spawn(follow(client, Arc::clone(&restrictions.state), shutdown));
        restrictions
    }

    /// Whether `subject` is restricted for `purpose` right now.
    ///
    /// # Errors
    /// [`RestrictionsError`] when the copy cannot be trusted; treat that as restricted, or
    /// fail the processing, never as unrestricted.
    pub fn is_restricted(
        &self,
        subject: &SubjectRef,
        purpose: &Purpose,
    ) -> Result<bool, RestrictionsError> {
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        if !state.synced {
            return Err(RestrictionsError::NotSynced);
        }
        if let Some(since) = state.down_since {
            let down = since.elapsed();
            if down > self.max_stale {
                return Err(RestrictionsError::Stale(down));
            }
        }
        let key = Key {
            tenant: subject.tenant().as_str().to_owned(),
            subject: subject.id().to_owned(),
            purpose: purpose.as_str().to_owned(),
        };
        Ok(state.restricted(&key, OffsetDateTime::now_utc()))
    }
}

async fn follow(client: TaskClient, state: Arc<RwLock<State>>, shutdown: CancellationToken) {
    let mut wait = Duration::from_millis(250);
    while !shutdown.is_cancelled() {
        let after = state
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .cursor
            .clone();
        let opened = tokio::select! {
            () = shutdown.cancelled() => return,
            opened = client.watch(pb::WatchRestrictionsRequest { after: after.clone() }) => opened,
        };
        match opened {
            Ok(mut stream) => {
                {
                    let mut s = state.write().unwrap_or_else(PoisonError::into_inner);
                    s.down_since = None;
                }
                wait = Duration::from_millis(250);
                loop {
                    let next = tokio::select! {
                        () = shutdown.cancelled() => return,
                        next = stream.next() => next,
                    };
                    match next {
                        Some(Ok(message)) => {
                            let mut s = state.write().unwrap_or_else(PoisonError::into_inner);
                            if let Some(r) = &message.restriction {
                                s.apply(r);
                            }
                            if !message.cursor.is_empty() {
                                s.cursor = Some(message.cursor);
                            }
                            // A resumed stream sends no marker: the copy it resumes is whole.
                            if message.synced {
                                s.synced = true;
                            }
                        }
                        Some(Err(status)) => {
                            tracing::warn!(%status, "tabula-remote lost the restriction stream");
                            break;
                        }
                        None => break,
                    }
                }
            }
            Err(status) => {
                tracing::warn!(%status, "tabula-remote could not watch restrictions");
            }
        }
        {
            let mut s = state.write().unwrap_or_else(PoisonError::into_inner);
            s.down_since.get_or_insert_with(Instant::now);
        }
        tokio::select! {
            () = shutdown.cancelled() => return,
            () = tokio::time::sleep(wait) => {}
        }
        wait = (wait * 2).min(Duration::from_secs(30));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn restriction(id: &str, subject: &str, lifted: Option<i64>) -> pb::Restriction {
        pb::Restriction {
            id: id.to_owned(),
            tenant: "default".to_owned(),
            subject_id: subject.to_owned(),
            purpose: "marketing".to_owned(),
            lifted_at: lifted.map(|seconds| prost_types::Timestamp { seconds, nanos: 0 }),
            ..pb::Restriction::default()
        }
    }

    #[test]
    fn restrictions_lift_one_by_one() {
        let mut state = State::default();
        let key = Key {
            tenant: "default".to_owned(),
            subject: "s-1".to_owned(),
            purpose: "marketing".to_owned(),
        };
        let now = OffsetDateTime::now_utc();
        state.apply(&restriction("r1", "s-1", None));
        state.apply(&restriction("r2", "s-1", None));
        assert!(state.restricted(&key, now));
        state.apply(&restriction("r1", "s-1", Some(now.unix_timestamp() - 10)));
        assert!(state.restricted(&key, now), "r2 still holds");
        state.apply(&restriction("r2", "s-1", Some(now.unix_timestamp() - 10)));
        assert!(!state.restricted(&key, now));
        // A lift in the future still restricts until it passes.
        state.apply(&restriction("r3", "s-1", Some(now.unix_timestamp() + 3600)));
        assert!(state.restricted(&key, now));
    }
}
