//! A local copy of the restrictions in force, for a service that checks many subjects and
//! cannot join the store's table.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::Duration;

use time::OffsetDateTime;

use crate::clock::Clock;
use crate::id::{SubjectRef, TenantId};
use crate::restriction::{
    MAX_RESTRICTION_PAGE, Purpose, RestrictionChange, RestrictionCursor, RestrictionFeed,
    RestrictionId,
};
use crate::store::StoreError;

/// Error returned by [`RestrictionCache::is_restricted`] when the copy is too old to answer.
///
/// That is when it is older than the cache allows, or was never filled. The caller decides what
/// an unknown answer means; for a purpose the subject may have objected to, treating it as
/// restricted is the safe reading.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the restriction cache is stale (last synchronised {synced_at:?})")]
#[non_exhaustive]
pub struct StaleRestrictions {
    /// When the last refresh that reached the end of the feed finished, `None` if none has.
    pub synced_at: Option<OffsetDateTime>,
}

/// Error returned by [`RestrictionCache::is_restricted`] and
/// [`RestrictionCache::restricted_purposes`] when the cache cannot answer.
///
/// Either way the answer is unknown, not "unrestricted".
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RestrictionCacheError {
    /// The copy is too old, or was never filled.
    #[error(transparent)]
    Stale(#[from] StaleRestrictions),
    /// The cache copies another tenant's restrictions.
    #[error("the restriction cache holds tenant {cached}, not {asked}")]
    OtherTenant {
        /// The tenant the cache copies.
        cached: TenantId,
        /// The tenant of the subject asked about.
        asked: TenantId,
    },
}

/// One (tenant, subject id, purpose) slot.
type Slot = (TenantId, String, Purpose);

#[derive(Default)]
struct State {
    /// The restriction in force for each slot.
    active: HashMap<Slot, RestrictionId>,
    cursor: Option<RestrictionCursor>,
    synced_at: Option<OffsetDateTime>,
}

/// The restrictions in force, copied from a [`RestrictionFeed`] and answered from memory.
///
/// [`Self::refresh`] reads every change since the last one and applies them together; the host
/// calls it on a timer, and may also call it when a `restriction.changed` event arrives. Answers
/// are as old as the last refresh that reached the end of the feed; past `max_age` the cache
/// refuses to answer rather than answer from an old copy. A cache of one tenant refuses to
/// answer for another.
///
/// The copy holds one entry per restriction in force: subject id, purpose and id. Cloning is
/// cheap and shares the copy. Safe to use from many threads; refreshes run one at a time.
#[derive(Clone)]
pub struct RestrictionCache {
    feed: Arc<dyn RestrictionFeed>,
    clock: Arc<dyn Clock>,
    tenant: Option<TenantId>,
    max_age: Duration,
    page: u32,
    state: Arc<RwLock<State>>,
    refresh_lock: Arc<futures::lock::Mutex<()>>,
}

impl std::fmt::Debug for RestrictionCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The copy names subjects: only its size is shown.
        let state = self.state.read().unwrap_or_else(PoisonError::into_inner);
        f.debug_struct("RestrictionCache")
            .field("tenant", &self.tenant)
            .field("max_age", &self.max_age)
            .field("active", &state.active.len())
            .field("synced_at", &state.synced_at)
            .finish_non_exhaustive()
    }
}

impl RestrictionCache {
    /// An empty cache over `feed`, of one tenant or (with `None`) every tenant, that answers
    /// while its last complete refresh is at most `max_age` old by `clock`.
    #[must_use]
    pub fn new(
        feed: Arc<dyn RestrictionFeed>,
        clock: Arc<dyn Clock>,
        tenant: Option<TenantId>,
        max_age: Duration,
    ) -> Self {
        Self {
            feed,
            clock,
            tenant,
            max_age,
            page: 1_000,
            state: Arc::new(RwLock::new(State::default())),
            refresh_lock: Arc::new(futures::lock::Mutex::new(())),
        }
    }

    /// Reads changes `page` at a time (1 to [`MAX_RESTRICTION_PAGE`], clamped; 1000 by
    /// default).
    #[must_use]
    pub fn with_page(mut self, page: u32) -> Self {
        self.page = page.clamp(1, MAX_RESTRICTION_PAGE);
        self
    }

    /// Reads every change since the last refresh, applies them together once it has read them
    /// all, and returns how many it read. Until then queries answer from the previous copy.
    ///
    /// The cache only counts as fresh again once a refresh reaches the end of the feed: a feed
    /// that holds changes back (see [`crate::RestrictionPage::held_back`]) ends the refresh
    /// early, applying what it read without renewing freshness.
    ///
    /// # Errors
    /// The feed's [`StoreError`]; the copy is then left as it was.
    pub async fn refresh(&self) -> Result<usize, StoreError> {
        let _one_at_a_time = self.refresh_lock.lock().await;
        let started = self.clock.now();
        let mut cursor = self.read_state().cursor;
        let mut staged: Vec<RestrictionChange> = Vec::new();
        let caught_up = loop {
            let page = self
                .feed
                .restriction_changes(self.tenant.as_ref(), cursor, self.page)
                .await?;
            let last_page = page.changes.len() < self.page as usize;
            if let Some(last) = page.changes.last() {
                cursor = Some(last.cursor);
            }
            staged.extend(page.changes);
            if last_page {
                break !page.held_back;
            }
        };
        let read = staged.len();
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        for change in staged {
            let r = change.restriction;
            let slot = (
                r.subject.tenant().clone(),
                r.subject.id().to_owned(),
                r.purpose,
            );
            if r.lifted_at.is_none() {
                state.active.insert(slot, r.id);
            } else if state.active.get(&slot) == Some(&r.id) {
                // Only the restriction that holds the slot frees it: a newer one may hold it
                // already.
                state.active.remove(&slot);
            }
        }
        state.cursor = cursor;
        if caught_up {
            // Fresh as of when this refresh began: later changes may not be in the copy.
            state.synced_at = Some(started);
        }
        Ok(read)
    }

    /// Whether `subject` has a restriction in force for `purpose`, as of the last refresh.
    ///
    /// # Errors
    /// [`RestrictionCacheError::Stale`] when no refresh has reached the end of the feed within
    /// `max_age`, [`RestrictionCacheError::OtherTenant`] for a subject of a tenant the cache
    /// does not copy.
    pub fn is_restricted(
        &self,
        subject: &SubjectRef,
        purpose: &Purpose,
    ) -> Result<bool, RestrictionCacheError> {
        let state = self.read_state();
        self.check_covered(&state, subject)?;
        let slot = (
            subject.tenant().clone(),
            subject.id().to_owned(),
            purpose.clone(),
        );
        Ok(state.active.contains_key(&slot))
    }

    /// The purposes `subject` may not be used for, as of the last refresh.
    ///
    /// # Errors
    /// As for [`Self::is_restricted`].
    pub fn restricted_purposes(
        &self,
        subject: &SubjectRef,
    ) -> Result<HashSet<Purpose>, RestrictionCacheError> {
        let state = self.read_state();
        self.check_covered(&state, subject)?;
        Ok(state
            .active
            .keys()
            .filter(|(tenant, id, _)| tenant == subject.tenant() && id == subject.id())
            .map(|(_, _, purpose)| purpose.clone())
            .collect())
    }

    /// When the last refresh that reached the end of the feed began, `None` if none has.
    #[must_use]
    pub fn synced_at(&self) -> Option<OffsetDateTime> {
        self.read_state().synced_at
    }

    /// How many restrictions in force the copy holds.
    #[must_use]
    pub fn len(&self) -> usize {
        self.read_state().active.len()
    }

    /// Whether the copy holds no restriction in force.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn read_state(&self) -> std::sync::RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn check_covered(
        &self,
        state: &State,
        subject: &SubjectRef,
    ) -> Result<(), RestrictionCacheError> {
        if let Some(cached) = &self.tenant
            && cached != subject.tenant()
        {
            return Err(RestrictionCacheError::OtherTenant {
                cached: cached.clone(),
                asked: subject.tenant().clone(),
            });
        }
        Ok(self.check_fresh(state)?)
    }

    fn check_fresh(&self, state: &State) -> Result<(), StaleRestrictions> {
        let refused = StaleRestrictions {
            synced_at: state.synced_at,
        };
        let synced = state.synced_at.ok_or(refused)?;
        if self.clock.now() - synced > self.max_age {
            return Err(refused);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Mutex;

    use async_trait::async_trait;

    use super::*;
    use crate::restriction::{Restriction, RestrictionBasis, RestrictionPage};

    /// A feed over a list of changes, the cursor being the index + 1. `fail_after` fails every
    /// read once that many reads succeeded; `held` holds back the changes from that index on.
    #[derive(Default)]
    struct Script {
        changes: Mutex<Vec<Restriction>>,
        fail: Mutex<bool>,
        fail_after: Mutex<Option<usize>>,
        held: Mutex<Option<usize>>,
    }

    #[async_trait]
    impl RestrictionFeed for Script {
        async fn restriction_changes(
            &self,
            tenant: Option<&TenantId>,
            after: Option<RestrictionCursor>,
            limit: u32,
        ) -> Result<RestrictionPage, StoreError> {
            {
                let mut fail_after = self.fail_after.lock().expect("lock");
                match fail_after.as_mut() {
                    Some(0) => return Err(StoreError::Backend("down".into())),
                    Some(n) => *n -= 1,
                    None => {}
                }
            }
            if *self.fail.lock().expect("lock") {
                return Err(StoreError::Backend("down".into()));
            }
            let from = after.map_or(0, |c| usize::try_from(c.parts().1).expect("index"));
            let all = self.changes.lock().expect("lock");
            let ready = self.held.lock().expect("lock").unwrap_or(all.len());
            let changes: Vec<_> = all
                .iter()
                .enumerate()
                .take(ready)
                .skip(from)
                .filter(|(_, r)| tenant.is_none_or(|t| r.subject.tenant() == t))
                .take(limit as usize)
                .map(|(i, r)| RestrictionChange {
                    cursor: RestrictionCursor::new(0, i64::try_from(i + 1).expect("index")),
                    restriction: r.clone(),
                })
                .collect();
            Ok(RestrictionPage {
                held_back: changes.len() < limit as usize && ready < all.len(),
                changes,
            })
        }
    }

    struct Clock(Mutex<OffsetDateTime>);

    impl crate::clock::Clock for Clock {
        fn now(&self) -> OffsetDateTime {
            *self.0.lock().expect("lock")
        }
    }

    fn restriction(subject: &str, purpose: &str) -> Restriction {
        Restriction {
            id: RestrictionId::new(),
            subject: SubjectRef::new(subject).expect("valid subject"),
            purpose: Purpose::new(purpose).expect("valid purpose"),
            basis: RestrictionBasis::Restriction,
            since: OffsetDateTime::UNIX_EPOCH,
            lifted_at: None,
            lift_due_at: None,
            lift_note: None,
            external_ref: None,
        }
    }

    fn lifted(mut r: Restriction) -> Restriction {
        r.lifted_at = Some(OffsetDateTime::UNIX_EPOCH);
        r.lift_note = Some("lifted".to_owned());
        r
    }

    fn setup() -> (Arc<Script>, Arc<Clock>, RestrictionCache) {
        let feed = Arc::new(Script::default());
        let clock = Arc::new(Clock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let cache =
            RestrictionCache::new(feed.clone(), clock.clone(), None, Duration::from_mins(1))
                .with_page(2);
        (feed, clock, cache)
    }

    #[test]
    fn the_cache_applies_every_page_and_follows_lifts() {
        futures::executor::block_on(applies_every_page_and_follows_lifts());
    }

    #[test]
    fn a_stale_cache_refuses_to_answer() {
        futures::executor::block_on(refuses_to_answer_when_stale());
    }

    #[test]
    fn a_failed_refresh_leaves_the_previous_copy() {
        futures::executor::block_on(leaves_the_previous_copy());
    }

    #[test]
    fn held_back_changes_keep_the_cache_from_renewing() {
        futures::executor::block_on(does_not_renew_while_held_back());
    }

    #[test]
    fn a_tenant_cache_refuses_other_tenants() {
        let feed = Arc::new(Script::default());
        let clock = Arc::new(Clock(Mutex::new(OffsetDateTime::UNIX_EPOCH)));
        let a = TenantId::new("a").expect("valid tenant");
        let cache = RestrictionCache::new(feed, clock, Some(a.clone()), Duration::from_mins(1));
        futures::executor::block_on(cache.refresh()).expect("refresh");
        let ads = Purpose::new("ads").expect("valid purpose");
        let own = SubjectRef::in_tenant(a.clone(), "s1").expect("valid subject");
        assert_eq!(cache.is_restricted(&own, &ads), Ok(false));
        let b = TenantId::new("b").expect("valid tenant");
        let other = SubjectRef::in_tenant(b.clone(), "s1").expect("valid subject");
        let refused = RestrictionCacheError::OtherTenant {
            cached: a,
            asked: b,
        };
        assert_eq!(cache.is_restricted(&other, &ads), Err(refused.clone()));
        assert_eq!(cache.restricted_purposes(&other), Err(refused));
    }

    async fn leaves_the_previous_copy() {
        let (feed, _, cache) = setup();
        let a = restriction("s1", "ads");
        feed.changes.lock().expect("lock").push(a.clone());
        cache.refresh().await.expect("refresh");

        // One transaction lifts `a` and restricts the same slot again; the first page (of two)
        // holds the lift, the second fails.
        let b = restriction("s1", "ads");
        feed.changes
            .lock()
            .expect("lock")
            .extend([restriction("s2", "ads"), lifted(a.clone()), b]);
        *feed.fail_after.lock().expect("lock") = Some(1);
        assert!(cache.refresh().await.is_err());
        assert_eq!(
            cache.is_restricted(&a.subject, &a.purpose),
            Ok(true),
            "the previous copy, not half of the change"
        );
        assert_eq!(cache.len(), 1);
        *feed.fail_after.lock().expect("lock") = None;
        assert_eq!(
            cache.refresh().await,
            Ok(3),
            "read again from the old cursor"
        );
        assert_eq!(cache.is_restricted(&a.subject, &a.purpose), Ok(true));
        assert_eq!(cache.len(), 2);
    }

    async fn does_not_renew_while_held_back() {
        let (feed, clock, cache) = setup();
        let a = restriction("s1", "ads");
        let b = restriction("s2", "ads");
        feed.changes
            .lock()
            .expect("lock")
            .extend([a.clone(), b.clone()]);
        *feed.held.lock().expect("lock") = Some(1);
        assert_eq!(cache.refresh().await, Ok(1), "what is ready is applied");
        assert_eq!(cache.synced_at(), None, "but does not count as caught up");
        assert!(cache.is_restricted(&a.subject, &a.purpose).is_err());

        *feed.held.lock().expect("lock") = None;
        cache.refresh().await.expect("refresh");
        assert_eq!(cache.is_restricted(&b.subject, &b.purpose), Ok(true));

        // Held back again later: the last complete refresh ages out.
        feed.changes
            .lock()
            .expect("lock")
            .push(restriction("s3", "ads"));
        *feed.held.lock().expect("lock") = Some(2);
        *clock.0.lock().expect("lock") += time::Duration::minutes(2);
        assert_eq!(cache.refresh().await, Ok(0));
        assert!(
            cache.is_restricted(&b.subject, &b.purpose).is_err(),
            "stale"
        );
    }

    async fn applies_every_page_and_follows_lifts() {
        let (feed, _, cache) = setup();
        let ads = Purpose::new("ads").expect("valid purpose");
        let a = restriction("s1", "ads");
        let b = restriction("s2", "ads");
        let c = restriction("s1", "mail");
        feed.changes
            .lock()
            .expect("lock")
            .extend([a.clone(), b.clone(), c.clone()]);
        assert!(
            cache.is_restricted(&a.subject, &ads).is_err(),
            "never filled"
        );
        assert_eq!(cache.refresh().await, Ok(3), "two pages of two");
        assert_eq!(cache.is_restricted(&a.subject, &ads), Ok(true));
        assert_eq!(
            cache.restricted_purposes(&a.subject).expect("fresh").len(),
            2
        );

        // s2's restriction lifts and a new one takes the slot in the same read; then a stale
        // lift of the old one must not free the slot again.
        let renewed = restriction("s2", "ads");
        feed.changes
            .lock()
            .expect("lock")
            .extend([lifted(b.clone()), renewed, lifted(b)]);
        assert_eq!(cache.refresh().await, Ok(3));
        assert_eq!(
            cache.is_restricted(&SubjectRef::new("s2").expect("valid"), &ads),
            Ok(true)
        );

        feed.changes.lock().expect("lock").push(lifted(a.clone()));
        assert_eq!(cache.refresh().await, Ok(1));
        assert_eq!(cache.is_restricted(&a.subject, &ads), Ok(false));
        assert_eq!(cache.len(), 2);
        assert_eq!(cache.refresh().await, Ok(0), "nothing new");
    }

    async fn refuses_to_answer_when_stale() {
        let (feed, clock, cache) = setup();
        let r = restriction("s1", "ads");
        feed.changes.lock().expect("lock").push(r.clone());
        cache.refresh().await.expect("refresh");
        *clock.0.lock().expect("lock") += time::Duration::minutes(2);
        assert_eq!(
            cache.is_restricted(&r.subject, &r.purpose),
            Err(RestrictionCacheError::Stale(StaleRestrictions {
                synced_at: Some(OffsetDateTime::UNIX_EPOCH)
            }))
        );
        *feed.fail.lock().expect("lock") = true;
        assert!(cache.refresh().await.is_err());
        assert!(
            cache.is_restricted(&r.subject, &r.purpose).is_err(),
            "still stale"
        );
        *feed.fail.lock().expect("lock") = false;
        cache.refresh().await.expect("refresh");
        assert_eq!(cache.is_restricted(&r.subject, &r.purpose), Ok(true));
    }
}
