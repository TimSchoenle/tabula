//! A conformance suite for store backends: the contract the worker relies on from a
//! [`JobStore`] and a [`RestrictionStore`], checked the same way on every backend.
//!
//! Each check takes a fresh, empty store and panics with a message naming the broken rule.
//! [`job_store_conformance!`](crate::job_store_conformance) and
//! [`restriction_store_conformance!`](crate::restriction_store_conformance) turn every check
//! into a `#[tokio::test]`; the calling crate needs `tokio` with the `macros` and `rt` features.
//!
//! ```ignore
//! tabula_testkit::job_store_conformance!(tabula_testkit::memory::MemoryStore::default());
//! tabula_testkit::restriction_store_conformance!(my_store().await);
//! ```
//!
//! The checks use fixed times from 2027 and leases of ten seconds, so a store under test should
//! use its default configuration.

#![expect(
    clippy::missing_panics_doc,
    reason = "every check panics on a broken rule, as the module docs say"
)]

use std::num::NonZeroU32;
use std::time::Duration;

use tabula_core::{
    ClaimedTask, Completion, CreateOutcome, ExtendOutcome, ExtensionReason, JobId, JobKind,
    JobStatus, JobStore, LedgerEntry, Namespace, NewJob, NewRestriction, Purpose, Restriction,
    RestrictionBasis, RestrictionId, RestrictionStore, Settle, SubjectDigest, SubjectIdentifiers,
    SubjectRef, TaskClass, TaskPhase, TenantId, WorkerId, WorkerProfile, latest_extension,
};
use time::OffsetDateTime;

/// The fixed time the checks start at.
fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap_or(OffsetDateTime::UNIX_EPOCH)
}

fn class() -> TaskClass {
    TaskClass::new("control").expect("a valid class")
}

fn worker() -> WorkerId {
    WorkerId::new("conformance").expect("a valid worker id")
}

fn profile() -> WorkerProfile {
    WorkerProfile {
        classes: vec![class()],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 10,
        lease: Duration::from_secs(10),
    }
}

fn subject(id: &str) -> SubjectRef {
    SubjectRef::new(id).expect("a valid subject")
}

fn new_job(kind: JobKind, subject_id: &str, deadline: Option<OffsetDateTime>) -> NewJob {
    NewJob {
        id: JobId::new(),
        kind,
        subject: Some(subject(subject_id)),
        identifiers: SubjectIdentifiers::new(),
        external_ref: "conformance".to_owned(),
        priority: 0,
        deadline,
        as_of: t0(),
        options: serde_json::json!({}),
        max_attempts: 3,
        singleton_class: class(),
    }
}

fn digest(n: u32) -> SubjectDigest {
    SubjectDigest::parse(format!("{n:064x}")).expect("a valid digest")
}

fn entry(tenant: &str, n: u32, job: JobId, at: OffsetDateTime) -> LedgerEntry {
    LedgerEntry {
        tenant: TenantId::new(tenant).expect("a valid tenant"),
        digest: digest(n),
        job,
        erased_at: at,
    }
}

async fn claim<S: JobStore + ?Sized>(store: &S, now: OffsetDateTime) -> ClaimedTask {
    store
        .claim(&worker(), &profile(), now)
        .await
        .expect("claim")
        .expect("a task is ready")
}

async fn complete<S: JobStore + ?Sized>(store: &S, task: &ClaimedTask, done: Completion) {
    let settled = store
        .complete(task.id, task.lease, done, t0())
        .await
        .expect("complete");
    assert_eq!(settled, Settle::Applied, "a held lease completes its task");
}

/// Runs a new erasure of `subject_id` up to its claimed finalize task, planning no sections.
async fn at_finalize<S: JobStore + ?Sized>(store: &S, subject_id: &str) -> ClaimedTask {
    let job = new_job(JobKind::Erase, subject_id, None);
    store.create_job(job, t0()).await.expect("create");
    let plan = claim(store, t0()).await;
    assert_eq!(plan.phase, TaskPhase::Plan);
    complete(store, &plan, Completion::default()).await;
    let verify = claim(store, t0()).await;
    assert_eq!(
        verify.phase,
        TaskPhase::Verify,
        "an erasure planning no sections verifies next"
    );
    complete(store, &verify, Completion::default()).await;
    let finalize = claim(store, t0()).await;
    assert_eq!(finalize.phase, TaskPhase::Finalize);
    finalize
}

/// `create_job_unless_active` returns the job already queued for the subject instead of a
/// second one, and creates again once that job ended.
pub async fn create_unless_active_returns_the_active_job<S: JobStore + ?Sized>(store: &S) {
    let first = new_job(JobKind::Export, "s1", None);
    let first_id = first.id;
    let created = store
        .create_job_unless_active(first, t0())
        .await
        .expect("create");
    assert_eq!(created, CreateOutcome::Created);
    let again = store
        .create_job_unless_active(new_job(JobKind::Export, "s1", None), t0())
        .await
        .expect("create");
    assert_eq!(again, CreateOutcome::Active(first_id));
    assert_eq!(
        store
            .active_job(JobKind::Export, &subject("s1"))
            .await
            .expect("active"),
        Some(first_id)
    );
    let erasure = store
        .create_job_unless_active(new_job(JobKind::Erase, "s1", None), t0())
        .await
        .expect("create");
    assert_eq!(
        erasure,
        CreateOutcome::Created,
        "another kind is another job"
    );
    // Erasures cannot be cancelled; an export can.
    store.cancel_job(first_id, t0()).await.expect("cancel");
    let after = store
        .create_job_unless_active(new_job(JobKind::Export, "s1", None), t0())
        .await
        .expect("create");
    assert_eq!(after, CreateOutcome::Created, "an ended job is not active");
}

/// A lease that expired and was claimed again settles nothing for its first holder.
pub async fn an_expired_lease_settles_nothing<S: JobStore + ?Sized>(store: &S) {
    store
        .create_job(new_job(JobKind::Erase, "s1", None), t0())
        .await
        .expect("create");
    let first = claim(store, t0()).await;
    let later = t0() + time::Duration::minutes(1);
    let reaped = store.reap(later).await.expect("reap");
    assert_eq!(reaped.requeued, 1, "the expired lease returns to the queue");
    let second = claim(store, later).await;
    assert_eq!(second.id, first.id);
    assert_ne!(second.lease, first.lease, "a new claim is a new lease");
    let stale = store
        .complete(first.id, first.lease, Completion::default(), later)
        .await
        .expect("complete");
    assert_eq!(stale, Settle::LeaseLost);
}

/// Identifiers a plan task reports replace the job's, and every later claim carries them.
pub async fn a_plan_records_resolved_identifiers<S: JobStore + ?Sized>(store: &S) {
    store
        .create_job(new_job(JobKind::Erase, "s1", None), t0())
        .await
        .expect("create");
    let plan = claim(store, t0()).await;
    assert!(plan.identifiers.is_empty());
    let resolved = SubjectIdentifiers::new()
        .with(
            Namespace::new("billing").expect("a valid namespace"),
            "cus_1",
        )
        .expect("valid identifiers");
    complete(
        store,
        &plan,
        Completion {
            identifiers: Some(resolved.clone()),
            ..Completion::default()
        },
    )
    .await;
    let verify = claim(store, t0()).await;
    assert_eq!(verify.identifiers, resolved);
}

/// Only a plan task may report identifiers.
pub async fn identifiers_from_a_later_task_are_refused<S: JobStore + ?Sized>(store: &S) {
    store
        .create_job(new_job(JobKind::Erase, "s1", None), t0())
        .await
        .expect("create");
    let plan = claim(store, t0()).await;
    complete(store, &plan, Completion::default()).await;
    let verify = claim(store, t0()).await;
    let refused = store
        .complete(
            verify.id,
            verify.lease,
            Completion {
                identifiers: Some(SubjectIdentifiers::new()),
                ..Completion::default()
            },
            t0(),
        )
        .await;
    assert!(refused.is_err(), "a verify task reported identifiers");
}

/// A finalize transaction commits only once its task was completed in it.
pub async fn a_finalize_transaction_needs_its_task<S: JobStore + ?Sized>(store: &S) {
    let finalize = at_finalize(store, "s1").await;
    let tx = store.begin().await.expect("begin");
    assert!(
        store.commit(tx).await.is_err(),
        "a finalize transaction committed without completing its task"
    );
    let mut tx = store.begin().await.expect("begin");
    let settled = store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, t0())
        .await
        .expect("finalize");
    assert_eq!(settled, Settle::Applied);
    store.commit(tx).await.expect("commit");
    let record = store
        .job(finalize.job_id)
        .await
        .expect("job")
        .expect("the job exists");
    assert_eq!(record.status, JobStatus::Succeeded);
}

/// Erasures recorded in a finalize transaction are listed in order, a page at a time; a second
/// entry for the same subject keeps the first; and a sweep removes those before its cutoff.
pub async fn the_ledger_lists_in_order_and_sweeps<S: JobStore + ?Sized>(store: &S) {
    let finalize = at_finalize(store, "s1").await;
    let job = finalize.job_id;
    let day = time::Duration::DAY;
    let entries = [
        entry("acme", 2, job, t0()),
        entry("acme", 1, job, t0()),
        entry("default", 3, job, t0() + day),
    ];
    let mut tx = store.begin().await.expect("begin");
    for e in &entries {
        store.record_erasure(tx.as_mut(), e).await.expect("record");
    }
    let duplicate = entry("acme", 1, job, t0() + day * 2);
    store
        .record_erasure(tx.as_mut(), &duplicate)
        .await
        .expect("a second entry for a subject is not an error");
    store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, t0())
        .await
        .expect("finalize");
    store.commit(tx).await.expect("commit");

    let first = store.erasures(None, 2).await.expect("page");
    assert_eq!(
        first,
        vec![entries[1].clone(), entries[0].clone()],
        "ordered by time, tenant and digest"
    );
    let rest = store.erasures(first.last(), 2).await.expect("page");
    assert_eq!(rest, vec![entries[2].clone()]);
    let past_the_end = store.erasures(rest.last(), 2).await.expect("page");
    assert_eq!(past_the_end, Vec::<LedgerEntry>::new());

    let swept = store.sweep_erasures(t0() + day).await.expect("sweep");
    assert_eq!(swept, 2, "the sweep removes entries before its cutoff only");
    assert_eq!(
        store.erasures(None, 10).await.expect("page"),
        vec![entries[2].clone()]
    );
}

/// An erasure recorded in a transaction that never commits is not in the ledger.
pub async fn a_dropped_transaction_records_no_erasure<S: JobStore + ?Sized>(store: &S) {
    let finalize = at_finalize(store, "s1").await;
    let mut tx = store.begin().await.expect("begin");
    store
        .record_erasure(tx.as_mut(), &entry("default", 1, finalize.job_id, t0()))
        .await
        .expect("record");
    drop(tx);
    assert_eq!(
        store.erasures(None, 10).await.expect("page"),
        Vec::<LedgerEntry>::new()
    );
}

/// Art. 12(3): a deadline extends once, to a later time no more than two further months out,
/// and only while the job is open and its deadline has not passed.
pub async fn a_deadline_extends_once_within_its_limit<S: JobStore + ?Sized>(store: &S) {
    let deadline = t0() + time::Duration::days(30);
    let job = new_job(JobKind::Export, "s1", Some(deadline));
    let id = job.id;
    store.create_job(job, t0()).await.expect("create");
    let reason = ExtensionReason::new("many linked accounts").expect("a valid reason");
    let latest = latest_extension(deadline);
    let extend = |until| store.extend_deadline(id, until, &reason, t0());

    assert_eq!(
        extend(latest + time::Duration::SECOND)
            .await
            .expect("extend"),
        ExtendOutcome::TooLate { latest }
    );
    assert_eq!(
        extend(deadline).await.expect("extend"),
        ExtendOutcome::NotLater
    );
    let past = store
        .extend_deadline(id, latest, &reason, deadline)
        .await
        .expect("extend");
    assert_eq!(past, ExtendOutcome::PastDeadline);
    assert_eq!(
        extend(latest).await.expect("extend"),
        ExtendOutcome::Extended
    );
    assert_eq!(
        extend(latest).await.expect("extend"),
        ExtendOutcome::AlreadyExtended
    );

    let record = store.job(id).await.expect("job").expect("the job exists");
    assert_eq!(record.deadline, Some(latest));
    let extension = record.extension.expect("the extension is recorded");
    assert_eq!(extension.original_deadline, deadline);
    assert_eq!(extension.extended_at, t0());
    assert_eq!(extension.reason, reason);
}

/// Extending refuses a missing job, a job without a deadline and an ended job.
pub async fn a_deadline_extension_needs_an_open_job_with_a_deadline<S: JobStore + ?Sized>(
    store: &S,
) {
    let reason = ExtensionReason::new("complex request").expect("a valid reason");
    let until = t0() + time::Duration::days(40);
    let missing = store
        .extend_deadline(JobId::new(), until, &reason, t0())
        .await
        .expect("extend");
    assert_eq!(missing, ExtendOutcome::NotFound);

    let open = new_job(JobKind::Export, "s1", None);
    let open_id = open.id;
    store.create_job(open, t0()).await.expect("create");
    let none = store
        .extend_deadline(open_id, until, &reason, t0())
        .await
        .expect("extend");
    assert_eq!(none, ExtendOutcome::NoDeadline);

    let ended = new_job(JobKind::Export, "s2", Some(t0() + time::Duration::days(30)));
    let ended_id = ended.id;
    store.create_job(ended, t0()).await.expect("create");
    store.cancel_job(ended_id, t0()).await.expect("cancel");
    let refused = store
        .extend_deadline(ended_id, until, &reason, t0())
        .await
        .expect("extend");
    assert_eq!(refused, ExtendOutcome::Ended);
}

/// `due_jobs` lists open jobs whose deadline falls before the bound, soonest first.
pub async fn due_jobs_are_listed_soonest_first<S: JobStore + ?Sized>(store: &S) {
    let day = time::Duration::DAY;
    let mut ids = Vec::new();
    for (n, days) in [(1, 20), (2, 10), (3, 15), (4, 60)] {
        let job = new_job(JobKind::Export, &format!("s{n}"), Some(t0() + day * days));
        ids.push(job.id);
        store.create_job(job, t0()).await.expect("create");
    }
    store
        .create_job(new_job(JobKind::Export, "s5", None), t0())
        .await
        .expect("create");
    store.cancel_job(ids[2], t0()).await.expect("cancel");

    let due = store.due_jobs(t0() + day * 30, 10).await.expect("due");
    let listed: Vec<_> = due.iter().map(|r| r.id).collect();
    assert_eq!(
        listed,
        vec![ids[1], ids[0]],
        "open jobs due before the bound, soonest first"
    );
    let limited = store.due_jobs(t0() + day * 30, 1).await.expect("due");
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].id, ids[1]);
}

fn new_restriction(subject_id: &str, purpose: &str, basis: RestrictionBasis) -> NewRestriction {
    NewRestriction {
        subject: subject(subject_id),
        purpose: Purpose::new(purpose).expect("a valid purpose"),
        basis,
        external_ref: Some("request-1".to_owned()),
    }
}

async fn restrict<S: RestrictionStore + ?Sized>(
    store: &S,
    restriction: &NewRestriction,
) -> RestrictionId {
    let mut tx = store.begin().await.expect("begin");
    let id = store
        .restrict(tx.as_mut(), restriction, t0())
        .await
        .expect("restrict");
    store.commit(tx).await.expect("commit");
    id
}

/// A second request for a purpose already restricted returns the restriction in force; an
/// objection upgrades it and a restriction does not downgrade it back.
pub async fn restricting_twice_keeps_one_restriction<S: RestrictionStore + ?Sized>(store: &S) {
    let plain = new_restriction("s1", "recsys.profiling", RestrictionBasis::Restriction);
    let objection = new_restriction("s1", "recsys.profiling", RestrictionBasis::Objection);
    let first = restrict(store, &plain).await;
    assert_eq!(restrict(store, &plain).await, first);
    assert_eq!(restrict(store, &objection).await, first);
    restrict(store, &plain).await;
    let active = store.active_for(&subject("s1")).await.expect("active");
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].basis, RestrictionBasis::Objection);
}

/// A lift ends a restriction once, keeps it in the history, and frees the purpose for a new
/// restriction.
pub async fn a_lift_ends_a_restriction_once<S: RestrictionStore + ?Sized>(store: &S) {
    let push = new_restriction("s2", "notify.push", RestrictionBasis::Restriction);
    let id = restrict(store, &push).await;
    restrict(
        store,
        &new_restriction("s2", "sync.pull", RestrictionBasis::Restriction),
    )
    .await;
    restrict(
        store,
        &new_restriction("other", "notify.push", RestrictionBasis::Restriction),
    )
    .await;

    let mut tx = store.begin().await.expect("begin");
    let lifted = store
        .lift(
            tx.as_mut(),
            id,
            "accuracy confirmed",
            t0() + time::Duration::DAY,
        )
        .await
        .expect("lift")
        .expect("it was in force");
    store.commit(tx).await.expect("commit");
    assert_eq!(lifted.lift_note.as_deref(), Some("accuracy confirmed"));
    assert!(!lifted.is_active());

    let mut tx = store.begin().await.expect("begin");
    let again = store
        .lift(tx.as_mut(), id, "again", t0())
        .await
        .expect("lift");
    assert!(again.is_none(), "a lifted restriction lifts only once");
    drop(tx);

    let s2 = subject("s2");
    assert_eq!(store.active_for(&s2).await.expect("active").len(), 1);
    assert_eq!(store.history_for(&s2).await.expect("history").len(), 2);
    let restricted = store
        .restricted_subjects(&TenantId::default(), &push.purpose)
        .await
        .expect("subjects");
    assert_eq!(restricted, vec![subject("other")]);
    assert_ne!(
        restrict(store, &push).await,
        id,
        "a lifted purpose restricts afresh"
    );
}

/// A restriction written in a transaction that never commits is not in force, and a lift needs
/// a note.
pub async fn an_uncommitted_restriction_is_not_in_force<S: RestrictionStore + ?Sized>(store: &S) {
    let mut tx = store.begin().await.expect("begin");
    store
        .restrict(
            tx.as_mut(),
            &new_restriction("s3", "recsys.profiling", RestrictionBasis::Objection),
            t0(),
        )
        .await
        .expect("restrict");
    drop(tx);
    assert_eq!(
        store.active_for(&subject("s3")).await.expect("active"),
        Vec::<Restriction>::new()
    );

    let id = restrict(
        store,
        &new_restriction("s4", "notify.push", RestrictionBasis::Restriction),
    )
    .await;
    let mut tx = store.begin().await.expect("begin");
    assert!(
        store.lift(tx.as_mut(), id, "   ", t0()).await.is_err(),
        "a lift without a note"
    );
}

/// Art. 18(3): a scheduled lift leaves the restriction in force until it is due, and takes
/// effect at the time announced.
pub async fn a_scheduled_lift_waits_until_due<S: RestrictionStore + ?Sized>(store: &S) {
    let s5 = subject("s5");
    let id = restrict(
        store,
        &new_restriction("s5", "recsys.profiling", RestrictionBasis::Restriction),
    )
    .await;
    let due = t0() + time::Duration::days(14);
    let mut tx = store.begin().await.expect("begin");
    let scheduled = store
        .schedule_lift(tx.as_mut(), id, "dispute resolved", due)
        .await
        .expect("schedule")
        .expect("in force");
    store.commit(tx).await.expect("commit");
    assert_eq!(scheduled.lift_due_at, Some(due));
    assert!(scheduled.is_active());

    let mut tx = store.begin().await.expect("begin");
    let twice = store
        .schedule_lift(tx.as_mut(), id, "twice", due)
        .await
        .expect("schedule");
    assert!(twice.is_none(), "one scheduled lift at a time");
    drop(tx);

    let early = store
        .lift_due(due - time::Duration::SECOND)
        .await
        .expect("lift due");
    assert_eq!(early, Vec::<Restriction>::new());
    assert_eq!(store.active_for(&s5).await.expect("active").len(), 1);
    let lifted = store
        .lift_due(due + time::Duration::DAY)
        .await
        .expect("lift due");
    assert_eq!(lifted.len(), 1);
    assert_eq!(lifted[0].lifted_at, Some(due));
    assert_eq!(
        store.active_for(&s5).await.expect("active"),
        Vec::<Restriction>::new()
    );
}

/// An objection over a restriction with a scheduled lift withdraws the lift.
pub async fn an_objection_withdraws_a_scheduled_lift<S: RestrictionStore + ?Sized>(store: &S) {
    let id = restrict(
        store,
        &new_restriction("s1", "recsys.profiling", RestrictionBasis::Restriction),
    )
    .await;
    let mut tx = store.begin().await.expect("begin");
    let scheduled = store
        .schedule_lift(
            tx.as_mut(),
            id,
            "accuracy confirmed",
            t0() + time::Duration::DAY,
        )
        .await
        .expect("schedule");
    assert!(scheduled.is_some());
    store.commit(tx).await.expect("commit");

    restrict(
        store,
        &new_restriction("s1", "recsys.profiling", RestrictionBasis::Objection),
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

/// A lift and a fresh restriction of the same purpose commit together in one transaction.
pub async fn a_lift_and_a_new_restriction_commit_together<S: RestrictionStore + ?Sized>(store: &S) {
    let push = new_restriction("s6", "notify.push", RestrictionBasis::Restriction);
    let old = restrict(store, &push).await;
    let mut tx = store.begin().await.expect("begin");
    store
        .lift(tx.as_mut(), old, "superseded", t0() + time::Duration::DAY)
        .await
        .expect("lift")
        .expect("in force");
    let renewed = store
        .restrict(tx.as_mut(), &push, t0() + time::Duration::DAY)
        .await
        .expect("restrict");
    store.commit(tx).await.expect("commit");
    assert_ne!(renewed, old, "a lifted restriction is not renewed in place");
    let active = store.active_for(&subject("s6")).await.expect("active");
    assert_eq!(
        active.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![renewed]
    );
}

/// The same subject id in another tenant is another subject.
pub async fn restrictions_are_kept_per_tenant<S: RestrictionStore + ?Sized>(store: &S) {
    let acme = TenantId::new("acme").expect("a valid tenant");
    let plain = new_restriction("s1", "notify.push", RestrictionBasis::Restriction);
    let in_acme = NewRestriction {
        subject: SubjectRef::in_tenant(acme.clone(), "s1").expect("a valid subject"),
        ..plain.clone()
    };
    let default_id = restrict(store, &plain).await;
    let acme_id = restrict(store, &in_acme).await;
    assert_ne!(default_id, acme_id);
    let active = store.active_for(&in_acme.subject).await.expect("active");
    assert_eq!(
        active.iter().map(|r| r.id).collect::<Vec<_>>(),
        vec![acme_id]
    );
    assert_eq!(active[0].subject, in_acme.subject);
    let restricted = store
        .restricted_subjects(&acme, &plain.purpose)
        .await
        .expect("subjects");
    assert_eq!(restricted, vec![in_acme.subject.clone()]);
}

/// Generates a `#[tokio::test]` per [`JobStore`](tabula_core::JobStore) check in
/// [`stores`](crate::stores). The argument is an expression, evaluated once per test, that
/// yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! job_store_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            create_unless_active_returns_the_active_job,
            an_expired_lease_settles_nothing,
            a_plan_records_resolved_identifiers,
            identifiers_from_a_later_task_are_refused,
            a_finalize_transaction_needs_its_task,
            the_ledger_lists_in_order_and_sweeps,
            a_dropped_transaction_records_no_erasure,
            a_deadline_extends_once_within_its_limit,
            a_deadline_extension_needs_an_open_job_with_a_deadline,
            due_jobs_are_listed_soonest_first
        );
    };
    (@each $fresh:expr; $($check:ident),+ $(,)?) => {
        $(
            #[tokio::test]
            async fn $check() {
                let store = $fresh;
                $crate::stores::$check::<_>(&store).await;
            }
        )+
    };
}

/// Generates a `#[tokio::test]` per [`RestrictionStore`](tabula_core::RestrictionStore) check in
/// [`stores`](crate::stores). The argument is an expression, evaluated once per test, that
/// yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! restriction_store_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            restricting_twice_keeps_one_restriction,
            a_lift_ends_a_restriction_once,
            an_uncommitted_restriction_is_not_in_force,
            a_scheduled_lift_waits_until_due,
            an_objection_withdraws_a_scheduled_lift,
            a_lift_and_a_new_restriction_commit_together,
            restrictions_are_kept_per_tenant
        );
    };
}
