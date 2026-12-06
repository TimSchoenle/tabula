//! Integration tests for processing restrictions. Needs Docker.
#![cfg(feature = "integration")]

mod support;

use tabula_core::{
    NewRestriction, Purpose, RestrictionBasis, RestrictionStore, SubjectRef, TenantId,
};
use tabula_store_pg::{PgJobStore, PgStoreConfig};
use time::OffsetDateTime;

fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("valid timestamp")
}

fn new(subject: &str, purpose: &str, basis: RestrictionBasis) -> NewRestriction {
    NewRestriction {
        subject: SubjectRef::new(subject).expect("subject"),
        purpose: Purpose::new(purpose).expect("purpose"),
        basis,
        external_ref: Some("request-1".to_owned()),
    }
}

async fn store() -> PgJobStore {
    PgJobStore::new(support::fresh_pool().await, PgStoreConfig::default())
}

async fn restrict(store: &PgJobStore, restriction: &NewRestriction) -> tabula_core::RestrictionId {
    let mut tx = store.begin().await.expect("begin");
    let id = store
        .restrict(&mut *tx, restriction, t0())
        .await
        .expect("restrict");
    RestrictionStore::commit(store, tx).await.expect("commit");
    id
}

/// Pins a second request for a purpose already restricted: it must return the restriction in
/// force, not add a second one a lift would leave behind, and an objection must upgrade it.
#[tokio::test]
async fn restricting_twice_keeps_one_restriction_and_an_objection_upgrades_it() {
    let store = store().await;
    let first = restrict(
        &store,
        &new("s1", "recsys.profiling", RestrictionBasis::Restriction),
    )
    .await;
    let again = restrict(
        &store,
        &new("s1", "recsys.profiling", RestrictionBasis::Restriction),
    )
    .await;
    assert_eq!(first, again);
    let objected = restrict(
        &store,
        &new("s1", "recsys.profiling", RestrictionBasis::Objection),
    )
    .await;
    assert_eq!(first, objected);
    let active = store
        .active_for(&SubjectRef::new("s1").expect("subject"))
        .await
        .expect("active");
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].basis, RestrictionBasis::Objection);
    // A restriction does not downgrade an objection back.
    restrict(
        &store,
        &new("s1", "recsys.profiling", RestrictionBasis::Restriction),
    )
    .await;
    let active = store
        .active_for(&SubjectRef::new("s1").expect("subject"))
        .await
        .expect("active");
    assert_eq!(active[0].basis, RestrictionBasis::Objection);
}

#[tokio::test]
async fn a_lift_ends_a_restriction_once_and_keeps_its_history() {
    let store = store().await;
    let subject = SubjectRef::new("s2").expect("subject");
    let id = restrict(
        &store,
        &new("s2", "notify.push", RestrictionBasis::Restriction),
    )
    .await;
    restrict(
        &store,
        &new("s2", "sync.anilist.pull", RestrictionBasis::Restriction),
    )
    .await;
    restrict(
        &store,
        &new("other", "notify.push", RestrictionBasis::Restriction),
    )
    .await;
    let push = Purpose::new("notify.push").expect("purpose");
    assert_eq!(
        store
            .restricted_subjects(&TenantId::default(), &push)
            .await
            .expect("subjects")
            .len(),
        2
    );

    let mut tx = store.begin().await.expect("begin");
    let lifted = store
        .lift(
            &mut *tx,
            id,
            "accuracy confirmed",
            t0() + time::Duration::days(3),
        )
        .await
        .expect("lift")
        .expect("it was in force");
    RestrictionStore::commit(&store, tx).await.expect("commit");
    assert_eq!(lifted.lift_note.as_deref(), Some("accuracy confirmed"));
    assert!(!lifted.is_active());

    let mut tx = store.begin().await.expect("begin");
    assert!(
        store
            .lift(&mut *tx, id, "again", t0())
            .await
            .expect("lift")
            .is_none(),
        "a lifted restriction lifts only once"
    );
    drop(tx);

    assert_eq!(store.active_for(&subject).await.expect("active").len(), 1);
    assert_eq!(store.history_for(&subject).await.expect("history").len(), 2);
    assert_eq!(
        store
            .restricted_subjects(&TenantId::default(), &push)
            .await
            .expect("subjects"),
        vec![SubjectRef::new("other").expect("subject")]
    );
    // Lifted, so the purpose can be restricted afresh.
    let renewed = restrict(
        &store,
        &new("s2", "notify.push", RestrictionBasis::Restriction),
    )
    .await;
    assert_ne!(renewed, id);
}

/// Pins the host's atomicity: a restriction written in a transaction that is never committed
/// must not be in force, so a request resolution that fails takes its restrictions with it.
#[tokio::test]
async fn an_uncommitted_restriction_is_not_in_force() {
    let store = store().await;
    let mut tx = store.begin().await.expect("begin");
    store
        .restrict(
            &mut *tx,
            &new("s3", "recsys.profiling", RestrictionBasis::Objection),
            t0(),
        )
        .await
        .expect("restrict");
    drop(tx);
    let active = store
        .active_for(&SubjectRef::new("s3").expect("subject"))
        .await
        .expect("active");
    assert_eq!(active.len(), 0, "{active:?}");
}

#[tokio::test]
async fn a_lift_without_a_note_is_refused() {
    let store = store().await;
    let id = restrict(
        &store,
        &new("s4", "notify.push", RestrictionBasis::Restriction),
    )
    .await;
    let mut tx = store.begin().await.expect("begin");
    assert!(store.lift(&mut *tx, id, "   ", t0()).await.is_err());
}

/// Pins Art. 18(3): a scheduled lift leaves the restriction in force until it is due, so the
/// subject is told before processing resumes, and the lift takes effect at the time announced.
#[tokio::test]
async fn a_scheduled_lift_stays_in_force_until_it_is_due() {
    let store = store().await;
    let subject = SubjectRef::new("s5").expect("subject");
    let id = restrict(
        &store,
        &new("s5", "recsys.profiling", RestrictionBasis::Restriction),
    )
    .await;
    let due = t0() + time::Duration::days(14);
    let mut tx = store.begin().await.expect("begin");
    let scheduled = store
        .schedule_lift(&mut *tx, id, "dispute resolved", due)
        .await
        .expect("schedule")
        .expect("in force");
    RestrictionStore::commit(&store, tx).await.expect("commit");
    assert_eq!(scheduled.lift_due_at, Some(due));
    assert!(scheduled.is_active());

    let mut tx = store.begin().await.expect("begin");
    assert!(
        store
            .schedule_lift(&mut *tx, id, "twice", due)
            .await
            .expect("schedule")
            .is_none(),
        "one scheduled lift at a time"
    );
    drop(tx);

    let early = store
        .lift_due(due - time::Duration::seconds(1))
        .await
        .expect("early pass");
    assert_eq!(early.len(), 0);
    assert_eq!(store.active_for(&subject).await.expect("active").len(), 1);
    let lifted = store
        .lift_due(due + time::Duration::days(1))
        .await
        .expect("due pass");
    assert_eq!(lifted.len(), 1);
    assert_eq!(lifted[0].lifted_at, Some(due));
    assert_eq!(store.active_for(&subject).await.expect("active").len(), 0);
}

/// Pins an objection over a restriction whose lift is already scheduled: the lift answered the
/// restriction, so the objection withdraws it and the restriction stays in force.
#[tokio::test]
async fn an_objection_withdraws_a_scheduled_lift() {
    let store = store().await;
    let id = restrict(
        &store,
        &new("s1", "recsys.profiling", RestrictionBasis::Restriction),
    )
    .await;
    let mut tx = store.begin().await.expect("begin");
    let scheduled = store
        .schedule_lift(
            &mut *tx,
            id,
            "accuracy confirmed",
            t0() + time::Duration::DAY,
        )
        .await
        .expect("schedule");
    assert!(scheduled.is_some());
    RestrictionStore::commit(&store, tx).await.expect("commit");

    restrict(
        &store,
        &new("s1", "recsys.profiling", RestrictionBasis::Objection),
    )
    .await;
    let restriction = store.get(id).await.expect("get").expect("restriction");
    assert_eq!(restriction.basis, RestrictionBasis::Objection);
    assert_eq!(restriction.lift_due_at, None);
    assert_eq!(restriction.lift_note, None);
    let lifted = store
        .lift_due(t0() + time::Duration::DAY * 2)
        .await
        .expect("lift due");
    assert!(lifted.is_empty(), "the withdrawn lift still ran");
}

#[tokio::test]
async fn restrictions_are_kept_per_tenant() {
    let store = store().await;
    let acme = TenantId::new("acme").expect("tenant");
    let in_acme = NewRestriction {
        subject: SubjectRef::in_tenant(acme.clone(), "s1").expect("subject"),
        ..new("s1", "notify.push", RestrictionBasis::Restriction)
    };
    let default_id = restrict(
        &store,
        &new("s1", "notify.push", RestrictionBasis::Restriction),
    )
    .await;
    let acme_id = restrict(&store, &in_acme).await;
    assert_ne!(
        default_id, acme_id,
        "the same id in another tenant is another subject"
    );

    let active = store.active_for(&in_acme.subject).await.expect("active");
    assert_eq!(
        active.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![acme_id]
    );
    assert_eq!(active[0].subject, in_acme.subject);
    let push = Purpose::new("notify.push").expect("purpose");
    assert_eq!(
        store
            .restricted_subjects(&acme, &push)
            .await
            .expect("subjects"),
        vec![in_acme.subject.clone()]
    );
}
