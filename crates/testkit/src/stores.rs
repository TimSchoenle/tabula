//! A conformance suite for store backends, checked the same way on every backend.
//!
//! It covers the contract the worker relies on from a [`JobStore`], a [`RestrictionStore`] and,
//! for the blob store each blob was written to, an [`ArtifactStore`] with its [`TicketStore`].
//!
//! Each check takes a fresh, empty store and panics with a message naming the broken rule.
//! [`job_store_conformance!`](crate::job_store_conformance),
//! [`restriction_store_conformance!`](crate::restriction_store_conformance) and
//! [`blob_record_conformance!`](crate::blob_record_conformance) turn every check into a
//! `#[tokio::test]`; the calling crate needs `tokio` with the `macros` and `rt` features.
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
    ArtifactId, ArtifactStore, AuditAction, AuditEvent, AuditStore, ClaimedTask, Completion,
    CreateOutcome, ExtendOutcome, ExtensionReason, JobId, JobKind, JobStatus, JobStore,
    LedgerEntry, Namespace, NewJob, NewRestriction, Purpose, Region, Restriction, RestrictionBasis,
    RestrictionChange, RestrictionCursor, RestrictionFeed, RestrictionId, RestrictionStore, Settle,
    SubjectDigest, SubjectIdentifiers, SubjectRef, TaskClass, TaskPhase, TenantId, WorkerId,
    WorkerProfile, latest_extension,
};
use tabula_core::{
    CatalogEntry, ErasePolicy, ExportPolicy, Protocol, RegisterRefusal, Registration,
    SectionCatalog, SectionInfo, SectionSpec, StoreError,
};
use tabula_core::{
    Deliverable, DeliveryFormat, MintOutcome, NewArtifact, NewTask, PartRecord, Partition, StoreId,
    TaskId, TicketDigest, TicketStore, VolumeDetails, VolumeRef, WrappedKey,
};
use tabula_core::{EndpointCursor, EndpointId, EventOutbox, FailureKind, OutboxEvent, PurgeReason};
use tabula_core::{Exemption, HoldBasis, HoldId, LeaseId, LegalHoldStore, NewHold};
use tabula_core::{
    NewRectification, NoticeCause, NoticeId, NoticeOutcome, RecipientId, RectificationId,
    RectificationStore,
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
    WorkerProfile::new(vec![class()], NonZeroU32::MIN, 10, Duration::from_secs(10))
}

fn subject(id: &str) -> SubjectRef {
    SubjectRef::new(id).expect("a valid subject")
}

fn new_job(kind: JobKind, subject_id: &str, deadline: Option<OffsetDateTime>) -> NewJob {
    let mut job = NewJob::new(
        kind,
        Some(subject(subject_id)),
        "conformance",
        t0(),
        class(),
    );
    job.deadline = deadline;
    job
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

/// A failure message is kept only up to [`MAX_ERROR_BYTES`](tabula_core::MAX_ERROR_BYTES): it
/// comes from section code, which may have formatted a row into it.
pub async fn a_long_failure_message_is_cut<S: JobStore + ?Sized>(store: &S) {
    let new = new_job(JobKind::Erase, "s1", None);
    let job = new.id;
    store.create_job(new, t0()).await.expect("create");
    let plan = claim(store, t0()).await;
    let message = "x".repeat(tabula_core::MAX_ERROR_BYTES * 4);
    let settled = store
        .fail(
            plan.id,
            plan.lease,
            FailureKind::Permanent,
            &message,
            None,
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(settled, Settle::Applied);
    let record = store.job(job).await.expect("job").expect("the job exists");
    let error = record.error.expect("the failed job keeps its error");
    assert!(
        error.len() <= tabula_core::MAX_ERROR_BYTES,
        "kept {} bytes",
        error.len()
    );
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

/// The region a job is created with comes back on every claim of its tasks; a job without one
/// claims without one.
pub async fn every_claim_carries_the_jobs_region<S: JobStore + ?Sized>(store: &S) {
    let eu = Region::new("eu-west").expect("a valid region");
    let tagged = {
        let mut v = new_job(JobKind::Erase, "s1", None);
        v.region = Some(eu.clone());
        v
    };
    store.create_job(tagged, t0()).await.expect("create");
    let plan = claim(store, t0()).await;
    assert_eq!(plan.region.as_ref(), Some(&eu));
    complete(store, &plan, Completion::default()).await;
    let verify = claim(store, t0()).await;
    assert_eq!(verify.phase, TaskPhase::Verify);
    assert_eq!(verify.region.as_ref(), Some(&eu));

    store
        .create_job(new_job(JobKind::Erase, "s2", None), t0())
        .await
        .expect("create");
    let untagged = claim(store, t0()).await;
    assert_eq!(untagged.phase, TaskPhase::Plan);
    assert_eq!(untagged.region, None);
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

/// A subject's jobs of both kinds are listed newest first, and another subject's are not.
pub async fn a_subjects_jobs_are_listed_newest_first<S: JobStore + ?Sized>(store: &S) {
    let minute = time::Duration::MINUTE;
    let export = new_job(JobKind::Export, "s1", None);
    store
        .create_job(export.clone(), t0())
        .await
        .expect("create");
    store
        .cancel_job(export.id, t0() + minute)
        .await
        .expect("cancel");
    let erase = new_job(JobKind::Erase, "s1", None);
    store
        .create_job(erase.clone(), t0() + minute * 2)
        .await
        .expect("create");
    store
        .create_job(new_job(JobKind::Export, "s2", None), t0() + minute * 3)
        .await
        .expect("create");

    let listed = store.subject_jobs(&subject("s1"), 10).await.expect("list");
    let ids: Vec<_> = listed.iter().map(|j| j.record.id).collect();
    assert_eq!(ids, vec![erase.id, export.id], "newest first, only s1's");
    assert_eq!(listed[1].created_at, t0());
    assert_eq!(listed[1].finished_at, Some(t0() + minute));
    assert_eq!(listed[0].finished_at, None);
    let limited = store.subject_jobs(&subject("s1"), 1).await.expect("list");
    assert_eq!(limited.len(), 1);
    assert_eq!(limited[0].record.id, erase.id);
}

fn new_restriction(subject_id: &str, purpose: &str, basis: RestrictionBasis) -> NewRestriction {
    let mut restriction = NewRestriction::new(
        subject(subject_id),
        Purpose::new(purpose).expect("a valid purpose"),
        basis,
    );
    restriction.external_ref = Some("request-1".to_owned());
    restriction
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
        .restricted_subjects(&TenantId::default(), &push.purpose, None, 100)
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
        .schedule_lift(tx.as_mut(), id, "dispute resolved", due, t0())
        .await
        .expect("schedule")
        .expect("in force");
    store.commit(tx).await.expect("commit");
    assert_eq!(scheduled.lift_due_at, Some(due));
    assert!(scheduled.is_active());

    let mut tx = store.begin().await.expect("begin");
    let twice = store
        .schedule_lift(tx.as_mut(), id, "twice", due, t0())
        .await
        .expect("schedule");
    assert!(twice.is_none(), "one scheduled lift at a time");
    drop(tx);

    let early = store
        .lift_due(due - time::Duration::SECOND, 10)
        .await
        .expect("lift due");
    assert_eq!(early, Vec::<Restriction>::new());
    assert_eq!(store.active_for(&s5).await.expect("active").len(), 1);
    let lifted = store
        .lift_due(due + time::Duration::DAY, 10)
        .await
        .expect("lift due");
    assert_eq!(lifted.len(), 1);
    assert_eq!(lifted[0].lifted_at, Some(due));
    assert_eq!(
        store.active_for(&s5).await.expect("active"),
        Vec::<Restriction>::new()
    );
}

/// Due lifts come a batch at a time, soonest due first.
pub async fn due_lifts_come_in_batches<S: RestrictionStore + ?Sized>(store: &S) {
    let mut scheduled = Vec::new();
    for (n, days) in [(1, 3), (2, 1), (3, 2)] {
        let id = restrict(
            store,
            &new_restriction(
                &format!("b{n}"),
                "notify.push",
                RestrictionBasis::Restriction,
            ),
        )
        .await;
        let due = t0() + time::Duration::days(days);
        let mut tx = store.begin().await.expect("begin");
        store
            .schedule_lift(tx.as_mut(), id, "resolved", due, t0())
            .await
            .expect("schedule")
            .expect("in force");
        store.commit(tx).await.expect("commit");
        scheduled.push((due, id));
    }
    scheduled.sort();
    let later = t0() + time::Duration::days(7);
    assert!(
        store.lift_due(later, 0).await.is_err(),
        "an empty batch would never end the loop"
    );
    let first = store.lift_due(later, 2).await.expect("lift due");
    let ids = |lifted: &[Restriction]| lifted.iter().map(|r| r.id).collect::<Vec<_>>();
    assert_eq!(ids(&first), [scheduled[0].1, scheduled[1].1]);
    let rest = store.lift_due(later, 2).await.expect("lift due");
    assert_eq!(ids(&rest), [scheduled[2].1]);
    let none = store.lift_due(later, 2).await.expect("lift due");
    assert_eq!(none, Vec::<Restriction>::new());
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
            t0(),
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
        .lift_due(t0() + time::Duration::DAY * 2, 10)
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
    let in_acme = {
        let mut v = plain.clone();
        v.subject = SubjectRef::in_tenant(acme.clone(), "s1").expect("a valid subject");
        v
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
        .restricted_subjects(&acme, &plain.purpose, None, 100)
        .await
        .expect("subjects");
    assert_eq!(restricted, vec![in_acme.subject.clone()]);
}

/// One subject is checked with one lookup, and the restricted subjects of a purpose come in
/// pages ordered by id.
pub async fn restriction_lookups_are_paged<S: RestrictionStore + ?Sized>(store: &S) {
    for id in ["p3", "p1", "p4", "p2"] {
        restrict(
            store,
            &new_restriction(id, "ads.targeting", RestrictionBasis::Restriction),
        )
        .await;
    }
    let ads = Purpose::new("ads.targeting").expect("a valid purpose");
    let other = Purpose::new("ads.reporting").expect("a valid purpose");
    assert!(
        store
            .is_restricted(&subject("p1"), &ads)
            .await
            .expect("lookup")
    );
    assert!(
        !store
            .is_restricted(&subject("p1"), &other)
            .await
            .expect("lookup")
    );
    assert!(
        !store
            .is_restricted(&subject("p9"), &ads)
            .await
            .expect("lookup")
    );

    let tenant = TenantId::default();
    let first = store
        .restricted_subjects(&tenant, &ads, None, 3)
        .await
        .expect("page");
    assert_eq!(first, vec![subject("p1"), subject("p2"), subject("p3")]);
    let rest = store
        .restricted_subjects(&tenant, &ads, Some("p3"), 3)
        .await
        .expect("page");
    assert_eq!(rest, vec![subject("p4")], "a short page is the last");
    assert!(
        store
            .restricted_subjects(&tenant, &ads, None, 0)
            .await
            .is_err(),
        "a page holds at least one subject"
    );
}

/// Changes after `after`, waiting a little for transactions elsewhere (on Postgres, of other
/// tests on the same server) that hold back what the feed may hand out.
async fn feed_after<S: RestrictionFeed + ?Sized>(
    store: &S,
    tenant: Option<&TenantId>,
    after: Option<RestrictionCursor>,
    at_least: usize,
) -> Vec<RestrictionChange> {
    let mut changes = Vec::new();
    for _ in 0..50 {
        changes = store
            .restriction_changes(tenant, after, 100)
            .await
            .expect("changes")
            .changes;
        if changes.len() >= at_least {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    changes
}

fn ids(changes: &[RestrictionChange]) -> Vec<RestrictionId> {
    changes.iter().map(|c| c.restriction.id).collect()
}

/// The feed hands out each restriction once per change, in order, as the change left it; one
/// changed twice between reads comes once, as it stands. A tenant's feed holds only its own.
pub async fn the_feed_hands_out_each_change_once<S>(store: &S)
where
    S: RestrictionStore + RestrictionFeed + ?Sized,
{
    let a = restrict(
        store,
        &new_restriction("f1", "ads.targeting", RestrictionBasis::Restriction),
    )
    .await;
    let b = restrict(
        store,
        &new_restriction("f2", "ads.targeting", RestrictionBasis::Restriction),
    )
    .await;
    let first = feed_after(store, None, None, 2).await;
    assert_eq!(ids(&first), vec![a, b]);
    assert!(first.windows(2).all(|w| w[0].cursor < w[1].cursor));
    let mut cursor = first.last().map(|c| c.cursor);
    assert_eq!(
        store
            .restriction_changes(None, cursor, 100)
            .await
            .expect("changes")
            .changes,
        Vec::new(),
        "nothing is handed out twice"
    );

    let mut tx = store.begin().await.expect("begin");
    store
        .lift(
            tx.as_mut(),
            a,
            "consent renewed",
            t0() + time::Duration::HOUR,
        )
        .await
        .expect("lift")
        .expect("in force");
    store.commit(tx).await.expect("commit");
    let mut tx = store.begin().await.expect("begin");
    store
        .schedule_lift(
            tx.as_mut(),
            b,
            "dispute resolved",
            t0() + time::Duration::DAY,
            t0() + time::Duration::HOUR,
        )
        .await
        .expect("schedule")
        .expect("in force");
    store.commit(tx).await.expect("commit");
    restrict(
        store,
        &new_restriction("f2", "ads.targeting", RestrictionBasis::Objection),
    )
    .await;

    let second = feed_after(store, None, cursor, 2).await;
    assert_eq!(ids(&second), vec![a, b], "b changed twice and comes once");
    assert!(second[0].cursor > first[1].cursor);
    assert!(!second[0].restriction.is_active());
    assert_eq!(second[1].restriction.basis, RestrictionBasis::Objection);
    assert_eq!(second[1].restriction.lift_due_at, None);
    cursor = second.last().map(|c| c.cursor);

    let acme = TenantId::new("acme").expect("a valid tenant");
    let in_acme = {
        let mut v = new_restriction("f1", "ads.targeting", RestrictionBasis::Restriction);
        v.subject = SubjectRef::in_tenant(acme.clone(), "f1").expect("a valid subject");
        v
    };
    let c = restrict(store, &in_acme).await;
    assert_eq!(ids(&feed_after(store, None, cursor, 1).await), vec![c]);
    assert_eq!(ids(&feed_after(store, Some(&acme), None, 1).await), vec![c]);
}

fn store_id(id: &str) -> StoreId {
    StoreId::new(id).expect("a valid store id")
}

/// Runs a new export through one section's plan and extract, recording its single part in
/// `store`, and returns the claimed assemble task.
async fn assembling_with_part<S: JobStore + ?Sized>(store: &S, part_store: &str) -> ClaimedTask {
    store
        .create_job(new_job(JobKind::Export, "s", None), t0())
        .await
        .expect("create");
    let fan_out = |phase: TaskPhase, partition: Option<Partition>| NewTask {
        id: TaskId::new(),
        phase,
        class: class(),
        section: Some("notes".to_owned()),
        partition,
        seq: 0,
        level: 0,
    };
    let plan = claim(store, t0()).await;
    assert_eq!(plan.phase, TaskPhase::Plan);
    let done = Completion {
        next: vec![fan_out(TaskPhase::SectionPlan, None)],
        ..Completion::default()
    };
    complete(store, &plan, done).await;
    let section = claim(store, t0()).await;
    assert_eq!(section.phase, TaskPhase::SectionPlan);
    let partition = Partition {
        bounds: serde_json::json!({}),
        cost: 1,
    };
    let done = Completion {
        next: vec![fan_out(TaskPhase::Extract, Some(partition))],
        ..Completion::default()
    };
    complete(store, &section, done).await;
    let extract = claim(store, t0()).await;
    assert_eq!(extract.phase, TaskPhase::Extract);
    let part = PartRecord {
        store: store_id(part_store),
        blob_key: format!("jobs/{}/sections/notes/part-00000.ndjson", extract.job_id),
        sha256: "0".repeat(64),
        rows: 1,
        bytes: 1,
    };
    let done = Completion {
        part: Some(part),
        ..Completion::default()
    };
    complete(store, &extract, done).await;
    let assemble = claim(store, t0()).await;
    assert_eq!(assemble.phase, TaskPhase::Assemble);
    assemble
}

fn volume(job: JobId, store: &str) -> NewArtifact {
    NewArtifact {
        id: ArtifactId::new(),
        volume: 1,
        store: store_id(store),
        blob_key: format!("jobs/{job}/archive/l/volume-001.zip.enc"),
        format: DeliveryFormat::Sealed,
        wrapped_key: WrappedKey {
            key_id: "k1".to_owned(),
            bytes: vec![1; 40],
        },
        sha256: "0".repeat(64),
        bytes: 1,
        expires_at: t0() + Duration::from_secs(3600),
        max_downloads: 3,
    }
}

/// A part comes back with the blob store it was recorded in.
pub async fn a_part_keeps_its_store<S: JobStore + ?Sized>(store: &S) {
    let assemble = assembling_with_part(store, "fast-disk").await;
    let parts = store.parts(assemble.job_id).await.expect("parts");
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0].record.store, store_id("fast-disk"));
}

/// An artifact's blob store comes back on its download grant and its purge claim, so the blob
/// is read and deleted where it was written.
pub async fn an_artifact_keeps_its_store<S>(store: &S)
where
    S: JobStore + ArtifactStore + TicketStore + ?Sized,
{
    let assemble = assembling_with_part(store, "fast-disk").await;
    let done = Completion {
        artifacts: vec![volume(assemble.job_id, "bucket")],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    let digest = TicketDigest::new("1".repeat(64)).expect("a valid digest");
    let minted = store
        .mint_ticket(
            assemble.job_id,
            1,
            &subject("s"),
            &digest,
            Duration::from_secs(60),
            t0(),
        )
        .await
        .expect("mint");
    assert_eq!(minted, MintOutcome::Minted);
    let grant = store
        .redeem_ticket(&digest, t0())
        .await
        .expect("redeem")
        .expect("a fresh ticket redeems");
    assert_eq!(grant.store, store_id("bucket"));
    let after_expiry = t0() + Duration::from_secs(7200);
    let claims = store
        .claim_purges(Duration::ZERO, Duration::from_secs(60), after_expiry, 10)
        .await
        .expect("claim purges");
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].store, store_id("bucket"));
}

/// A downloadable volume's details are the recorded ones, with the downloads a redemption used
/// taken off; another subject sees none.
pub async fn a_volume_shows_its_details<S>(store: &S)
where
    S: JobStore + ArtifactStore + TicketStore + ?Sized,
{
    let assemble = assembling_with_part(store, "fast-disk").await;
    let job = assemble.job_id;
    let done = Completion {
        artifacts: vec![volume(job, "bucket")],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    let mut expected = VolumeDetails::new(1, DeliveryFormat::Sealed);
    expected.bytes = Some(1);
    expected.sha256 = Some("0".repeat(64));
    expected.expires_at = Some(t0() + Duration::from_secs(3600));
    expected.downloads_left = Some(3);
    let details = store
        .volume_details(job, &subject("s"), t0())
        .await
        .expect("details");
    assert_eq!(details, [expected.clone()]);
    download(store, job, '3', t0()).await;
    expected.downloads_left = Some(2);
    let details = store
        .volume_details(job, &subject("s"), t0())
        .await
        .expect("details");
    assert_eq!(details, [expected]);
    let others = store
        .volume_details(job, &subject("other"), t0())
        .await
        .expect("details");
    assert_eq!(
        others,
        Vec::<VolumeDetails>::new(),
        "another subject's volumes were listed"
    );
}

/// Purging an ended export's volumes drops them from the downloadable list, spends their
/// tickets, and counts each once.
pub async fn purged_volumes_are_no_longer_offered<S>(store: &S)
where
    S: JobStore + ArtifactStore + TicketStore + ?Sized,
{
    let assemble = assembling_with_part(store, "fast-disk").await;
    let job = assemble.job_id;
    let done = Completion {
        artifacts: vec![volume(job, "bucket")],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    let digest = TicketDigest::new("2".repeat(64)).expect("a valid digest");
    let minted = store
        .mint_ticket(
            job,
            1,
            &subject("s"),
            &digest,
            Duration::from_secs(60),
            t0(),
        )
        .await
        .expect("mint");
    assert_eq!(minted, MintOutcome::Minted);
    assert_eq!(store.purge_volumes(job, t0()).await.expect("purge"), 1);
    assert_eq!(store.purge_volumes(job, t0()).await.expect("purge"), 0);
    let left = store
        .volume_details(job, &subject("s"), t0())
        .await
        .expect("details");
    assert_eq!(left, Vec::<VolumeDetails>::new());
    assert!(
        store
            .redeem_ticket(&digest, t0())
            .await
            .expect("redeem")
            .is_none(),
        "a ticket outlived the purge"
    );
}

/// An ended job is pruned only once its blob sweeps are done and none of its artifacts still has
/// its blob, and only when it ended before the cutoff; open jobs stay.
pub async fn ended_jobs_are_pruned_once_swept_and_purged<S>(store: &S)
where
    S: JobStore + ArtifactStore + ?Sized,
{
    let assemble = assembling_with_part(store, "fast-disk").await;
    let job = assemble.job_id;
    let done = Completion {
        artifacts: vec![volume(job, "bucket")],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    while let Some(task) = store
        .claim(&worker(), &profile(), t0())
        .await
        .expect("claim")
    {
        complete(store, &task, Completion::default()).await;
    }
    let ended = store.job(job).await.expect("job").expect("the job exists");
    assert!(ended.status.is_terminal(), "the export ran to its end");
    let open = new_job(JobKind::Erase, "other", None);
    let open_id = open.id;
    store.create_job(open, t0()).await.expect("create");
    let later = t0() + Duration::from_hours(24);
    let prune = |before| store.prune_jobs(before, 10);
    assert_eq!(prune(later).await.expect("prune"), 0, "blobs not swept yet");
    for _ in 0..tabula_core::BLOB_SWEEPS {
        let due = store
            .blob_sweeps_due(Duration::ZERO, later, 10)
            .await
            .expect("sweeps due");
        assert_eq!(due.len(), 1, "only the ended job is swept");
        let begun = store
            .begin_blob_sweep(due[0], Duration::from_secs(60), later)
            .await
            .expect("begin sweep");
        assert!(begun);
        store
            .record_blob_sweep(due[0], later)
            .await
            .expect("record sweep");
    }
    assert_eq!(
        prune(later).await.expect("prune"),
        0,
        "the artifact still has its blob"
    );
    for claim in store
        .claim_purges(Duration::ZERO, Duration::from_secs(60), later, 10)
        .await
        .expect("claim purges")
    {
        assert!(store.finish_purge(&claim, later).await.expect("finish"));
    }
    assert_eq!(
        prune(t0()).await.expect("prune"),
        0,
        "a job that ended at the cutoff is kept"
    );
    assert_eq!(prune(later).await.expect("prune"), 1);
    assert!(store.job(job).await.expect("job").is_none());
    assert_eq!(store.parts(job).await.expect("parts").len(), 0);
    assert!(
        store.job(open_id).await.expect("job").is_some(),
        "an open job is never pruned"
    );
    assert_eq!(prune(later).await.expect("prune"), 0);
}

/// A failed erasure is never pruned, however old: its subject stays frozen until it is retried.
pub async fn a_failed_erasure_is_never_pruned<S>(store: &S)
where
    S: JobStore + ArtifactStore + ?Sized,
{
    let new = new_job(JobKind::Erase, "s1", None);
    let job = new.id;
    store.create_job(new, t0()).await.expect("create");
    let plan = claim(store, t0()).await;
    let settled = store
        .fail(
            plan.id,
            plan.lease,
            FailureKind::Permanent,
            "source unavailable",
            None,
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(settled, Settle::Applied);
    let later = t0() + Duration::from_hours(24);
    for _ in 0..tabula_core::BLOB_SWEEPS {
        let due = store
            .blob_sweeps_due(Duration::ZERO, later, 10)
            .await
            .expect("sweeps due");
        assert_eq!(due.len(), 1, "the failed erasure is swept");
        assert_eq!(due[0].job, job);
        assert!(
            store
                .begin_blob_sweep(due[0], Duration::from_secs(60), later)
                .await
                .expect("begin sweep")
        );
        store
            .record_blob_sweep(due[0], later)
            .await
            .expect("record sweep");
    }
    assert_eq!(store.prune_jobs(later, 10).await.expect("prune"), 0);
    assert!(store.job(job).await.expect("job").is_some());
}

/// An artifact's format comes back on its download grant, and its wrapped key is offered to its
/// own subject while the volume can still be downloaded, without counting a download.
pub async fn an_artifact_keeps_its_format_and_offers_its_key<S>(store: &S)
where
    S: JobStore + ArtifactStore + TicketStore + ?Sized,
{
    let assemble = assembling_with_part(store, "fast-disk").await;
    let job = assemble.job_id;
    let mut artifact = volume(job, "bucket");
    artifact.format = DeliveryFormat::AesZip;
    artifact.max_downloads = 1;
    let (id, wrapped_key) = (artifact.id, artifact.wrapped_key.clone());
    let done = Completion {
        artifacts: vec![artifact],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    let owner = subject("s");
    let at = |volume, subject, now| {
        store.deliverable(
            VolumeRef {
                job,
                volume,
                subject,
            },
            now,
        )
    };
    let offered = at(1, &owner, t0())
        .await
        .expect("deliverable")
        .expect("the subject's volume is offered");
    assert_eq!(
        offered,
        Deliverable {
            artifact: id,
            volume: 1,
            format: DeliveryFormat::AesZip,
            wrapped_key,
        }
    );
    assert_eq!(at(2, &owner, t0()).await.expect("deliverable"), None);
    assert_eq!(
        store
            .deliverables(job, &owner, t0())
            .await
            .expect("deliverables"),
        vec![offered.clone()]
    );
    assert_eq!(
        store
            .deliverables(job, &subject("other"), t0())
            .await
            .expect("deliverables"),
        Vec::new(),
        "another subject's job lists nothing"
    );
    assert_eq!(
        store.job(job).await.expect("job").map(|j| j.subject),
        Some(Some(owner.clone())),
        "the record names its subject"
    );
    let other = subject("other");
    assert_eq!(
        at(1, &other, t0()).await.expect("deliverable"),
        None,
        "another subject is offered nothing"
    );
    let expired = t0() + Duration::from_secs(7200);
    assert_eq!(at(1, &owner, expired).await.expect("deliverable"), None);

    let digest = TicketDigest::new("2".repeat(64)).expect("a valid digest");
    let minted = store
        .mint_ticket(job, 1, &owner, &digest, Duration::from_secs(60), t0())
        .await
        .expect("mint");
    assert_eq!(
        minted,
        MintOutcome::Minted,
        "the lookup counted no download"
    );
    let grant = store
        .redeem_ticket(&digest, t0())
        .await
        .expect("redeem")
        .expect("a fresh ticket redeems");
    assert_eq!(grant.format, DeliveryFormat::AesZip);
    assert_eq!(
        at(1, &owner, t0()).await.expect("deliverable"),
        None,
        "a volume out of downloads is offered no more"
    );
}

/// A blob is an orphan in a store that holds no record of it, even when another store's record
/// has the same key: placement can write one key to several stores over time.
pub async fn orphans_are_judged_per_store<S>(store: &S)
where
    S: JobStore + ArtifactStore + ?Sized,
{
    let assemble = assembling_with_part(store, "fast-disk").await;
    let parts = store.parts(assemble.job_id).await.expect("parts");
    let artifact = volume(assemble.job_id, "bucket");
    let artifact_key = artifact.blob_key.clone();
    let done = Completion {
        artifacts: vec![artifact],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    let keys = vec![parts[0].record.blob_key.clone(), artifact_key.clone()];
    let mut lock = store
        .lock_orphans()
        .await
        .expect("lock")
        .expect("no other sweeper holds the lock");
    let mut in_disk = lock
        .unreferenced(&store_id("fast-disk"), &keys, t0())
        .await
        .expect("unreferenced");
    in_disk.sort();
    assert_eq!(in_disk, vec![artifact_key.clone()]);
    let in_bucket = lock
        .unreferenced(&store_id("bucket"), &keys, t0())
        .await
        .expect("unreferenced");
    assert_eq!(in_bucket, vec![parts[0].record.blob_key.clone()]);
    let elsewhere = lock
        .unreferenced(&store_id("other"), &keys, t0())
        .await
        .expect("unreferenced");
    assert_eq!(elsewhere.len(), 2, "no record names the third store");
}

/// A job's trail with each event's time and action, sorted by both: the order of events one
/// change records is the store's own. Checks that `seq` rises and that every event is the job's.
async fn trail<S: AuditStore + ?Sized>(store: &S, job: JobId) -> Vec<(OffsetDateTime, String)> {
    let events = store.job_audit(job).await.expect("audit");
    assert!(
        events.windows(2).all(|w| w[0].seq < w[1].seq),
        "seq rises: {events:?}"
    );
    assert!(
        events.iter().all(|e| e.job == Some(job)),
        "only the job's events"
    );
    let mut trail: Vec<(OffsetDateTime, String)> = events
        .iter()
        .map(|e: &AuditEvent| {
            let action = serde_json::to_string(&e.action).expect("serializes");
            (e.at, action)
        })
        .collect();
    trail.sort();
    trail
}

fn expected(mut events: Vec<(OffsetDateTime, AuditAction)>) -> Vec<(OffsetDateTime, String)> {
    let mut trail: Vec<(OffsetDateTime, String)> = events
        .drain(..)
        .map(|(at, action)| (at, serde_json::to_string(&action).expect("serializes")))
        .collect();
    trail.sort();
    trail
}

fn status(kind: JobKind, from: JobStatus, to: JobStatus) -> AuditAction {
    AuditAction::JobStatus {
        kind: Some(kind),
        from,
        to,
        error: None,
    }
}

/// Mints a ticket for volume 1 of `job` and redeems it at `at`.
async fn download<S>(store: &S, job: JobId, digest: char, at: OffsetDateTime)
where
    S: TicketStore + ?Sized,
{
    let digest = TicketDigest::new(digest.to_string().repeat(64)).expect("a valid digest");
    let minted = store
        .mint_ticket(job, 1, &subject("s"), &digest, Duration::from_secs(60), at)
        .await
        .expect("mint");
    assert_eq!(minted, MintOutcome::Minted);
    store
        .redeem_ticket(&digest, at)
        .await
        .expect("redeem")
        .expect("a fresh ticket redeems");
}

/// An export's trail records its creation, start, part, volume, success, download and purge,
/// each at the time of the call that made it.
pub async fn an_export_leaves_its_trail<S>(store: &S)
where
    S: JobStore + ArtifactStore + TicketStore + AuditStore + ?Sized,
{
    let assemble = assembling_with_part(store, "disk").await;
    let job = assemble.job_id;
    let artifact = volume(job, "disk");
    let (id, expires_at) = (artifact.id, artifact.expires_at);
    let done = Completion {
        artifacts: vec![artifact],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    let later = t0() + Duration::from_secs(60);
    download(store, job, '3', later).await;
    // A redemption that read its clock before the first one but commits after it keeps its own
    // time, though the artifact's last download stays the later one.
    let earlier = later - Duration::from_secs(30);
    download(store, job, '4', earlier).await;
    let expired = t0() + Duration::from_secs(7200);
    let claims = store
        .claim_purges(Duration::ZERO, Duration::from_secs(60), expired, 10)
        .await
        .expect("claim purges");
    assert_eq!(claims.len(), 1);

    let job_status = store.job(job).await.expect("job").expect("exists").status;
    let mut events = vec![
        (
            t0(),
            AuditAction::JobCreated {
                kind: JobKind::Export,
                deadline: None,
                region: None,
            },
        ),
        (
            t0(),
            status(JobKind::Export, JobStatus::Queued, JobStatus::Running),
        ),
        (
            t0(),
            AuditAction::PartRecorded {
                section: "notes".to_owned(),
                seq: 0,
                rows: 1,
                bytes: 1,
            },
        ),
        (
            t0(),
            AuditAction::ArtifactCreated {
                artifact: id,
                volume: 1,
                bytes: 1,
                expires_at,
            },
        ),
        (
            later,
            AuditAction::ArtifactDownloaded {
                artifact: id,
                volume: 1,
                downloads: 1,
            },
        ),
        (
            earlier,
            AuditAction::ArtifactDownloaded {
                artifact: id,
                volume: 1,
                downloads: 2,
            },
        ),
        (
            expired,
            AuditAction::ArtifactPurged {
                artifact: id,
                volume: 1,
                reason: PurgeReason::Expired,
            },
        ),
    ];
    assert_eq!(
        job_status,
        JobStatus::Succeeded,
        "an export succeeds with its volumes"
    );
    events.push((
        t0(),
        status(JobKind::Export, JobStatus::Running, JobStatus::Succeeded),
    ));
    assert_eq!(trail(store, job).await, expected(events));
}

/// An erasure's trail records each erased partition, each verified section and the success.
pub async fn an_erasure_leaves_its_trail<S: JobStore + AuditStore + ?Sized>(store: &S) {
    let created = new_job(JobKind::Erase, "s1", None);
    let job = created.id;
    store.create_job(created, t0()).await.expect("create");
    let task = |phase: TaskPhase, seq: u32| NewTask {
        id: TaskId::new(),
        phase,
        class: class(),
        section: Some("notes".to_owned()),
        partition: (phase == TaskPhase::Erase).then(|| Partition {
            bounds: serde_json::json!({}),
            cost: 1,
        }),
        seq,
        level: 0,
    };
    let plan = claim(store, t0()).await;
    let done = Completion {
        next: vec![task(TaskPhase::Erase, 0), task(TaskPhase::Erase, 1)],
        ..Completion::default()
    };
    complete(store, &plan, done).await;
    for _ in 0..2 {
        let erase = claim(store, t0()).await;
        assert_eq!(erase.phase, TaskPhase::Erase);
        complete(store, &erase, Completion::default()).await;
    }
    let verify = claim(store, t0()).await;
    assert_eq!(verify.phase, TaskPhase::Verify);
    let done = Completion {
        next: vec![task(TaskPhase::SectionVerify, 0)],
        ..Completion::default()
    };
    complete(store, &verify, done).await;
    let section = claim(store, t0()).await;
    assert_eq!(section.phase, TaskPhase::SectionVerify);
    complete(store, &section, Completion::default()).await;
    let finalize = claim(store, t0()).await;
    assert_eq!(finalize.phase, TaskPhase::Finalize);
    let mut tx = store.begin().await.expect("begin");
    let settled = store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, t0())
        .await
        .expect("finalize");
    assert_eq!(settled, Settle::Applied);
    store.commit(tx).await.expect("commit");

    let erased = |seq| AuditAction::SectionErased {
        section: "notes".to_owned(),
        seq,
    };
    let events = vec![
        (
            t0(),
            AuditAction::JobCreated {
                kind: JobKind::Erase,
                deadline: None,
                region: None,
            },
        ),
        (
            t0(),
            status(JobKind::Erase, JobStatus::Queued, JobStatus::Running),
        ),
        (t0(), erased(0)),
        (t0(), erased(1)),
        (
            t0(),
            AuditAction::SectionVerified {
                section: "notes".to_owned(),
            },
        ),
        (
            t0(),
            status(JobKind::Erase, JobStatus::Running, JobStatus::Succeeded),
        ),
    ];
    assert_eq!(trail(store, job).await, expected(events));
}

/// A deadline extension, a task failing for good and the job failing with it are recorded.
pub async fn an_extension_and_a_failure_are_recorded<S: JobStore + AuditStore + ?Sized>(store: &S) {
    let deadline = t0() + time::Duration::days(30);
    let created = new_job(JobKind::Export, "s1", Some(deadline));
    let job = created.id;
    store.create_job(created, t0()).await.expect("create");
    let reason = ExtensionReason::new("many linked accounts").expect("a valid reason");
    let latest = latest_extension(deadline);
    let extended = store
        .extend_deadline(job, latest, &reason, t0())
        .await
        .expect("extend");
    assert_eq!(extended, ExtendOutcome::Extended);
    let later = t0() + Duration::from_secs(5);
    let plan = claim(store, later).await;
    let failed = store
        .fail(
            plan.id,
            plan.lease,
            FailureKind::Permanent,
            "source unavailable",
            None,
            later,
        )
        .await
        .expect("fail");
    assert_eq!(failed, Settle::Applied);

    let events = vec![
        (
            t0(),
            AuditAction::JobCreated {
                kind: JobKind::Export,
                deadline: Some(deadline),
                region: None,
            },
        ),
        (
            t0(),
            AuditAction::DeadlineExtended {
                deadline: latest,
                original: deadline,
                reason: "many linked accounts".to_owned(),
            },
        ),
        (
            later,
            status(JobKind::Export, JobStatus::Queued, JobStatus::Running),
        ),
        (
            later,
            AuditAction::TaskFailed {
                phase: TaskPhase::Plan,
                section: None,
                error: Some("source unavailable".to_owned()),
            },
        ),
        (
            later,
            AuditAction::JobStatus {
                kind: Some(JobKind::Export),
                from: JobStatus::Running,
                to: JobStatus::Failed,
                error: Some("source unavailable".to_owned()),
            },
        ),
    ];
    assert_eq!(trail(store, job).await, expected(events));
}

/// A requested purge is in the job's trail: the in-memory store once changed the artifact without
/// its audit guard, so `job_audit` never showed the purge.
pub async fn a_requested_purge_is_audited<S>(store: &S)
where
    S: JobStore + ArtifactStore + TicketStore + AuditStore + ?Sized,
{
    let assemble = assembling_with_part(store, "disk").await;
    let job = assemble.job_id;
    let artifact = volume(job, "disk");
    let id = artifact.id;
    let done = Completion {
        artifacts: vec![artifact],
        ..Completion::default()
    };
    complete(store, &assemble, done).await;
    assert_eq!(store.purge_volumes(job, t0()).await.expect("purge"), 1);
    let trail = store.job_audit(job).await.expect("audit");
    assert!(
        trail.iter().any(|e| e.action
            == AuditAction::ArtifactPurged {
                artifact: id,
                volume: 1,
                reason: PurgeReason::Requested,
            }),
        "the requested purge is missing from the trail: {trail:?}"
    );
}

/// Sweeping deletes the events before the cutoff, of every job, and later events keep rising.
pub async fn the_trail_sweeps_by_time<S: JobStore + AuditStore + ?Sized>(store: &S) {
    let first = new_job(JobKind::Export, "s1", None);
    let first_id = first.id;
    store.create_job(first, t0()).await.expect("create");
    let later = t0() + Duration::from_secs(3600);
    let second = new_job(JobKind::Export, "s2", None);
    let second_id = second.id;
    store.create_job(second, later).await.expect("create");
    let before = store.job_audit(second_id).await.expect("audit");
    assert_eq!(store.sweep_audit(later).await.expect("sweep"), 1);
    assert_eq!(
        store.job_audit(first_id).await.expect("audit"),
        Vec::<AuditEvent>::new()
    );
    assert_eq!(store.job_audit(second_id).await.expect("audit"), before);
    store.cancel_job(second_id, later).await.expect("cancel");
    let after = store.job_audit(second_id).await.expect("audit");
    assert_eq!(after.len(), 2);
    assert!(
        after[1].seq > before[0].seq,
        "seq keeps rising after a sweep"
    );
    assert_eq!(store.sweep_audit(later).await.expect("sweep"), 0);
}

/// A restriction's trail records it put in force, its lift scheduled, the objection that
/// withdrew the lift, and its lift, each at the time of the call; no job's trail holds them.
pub async fn a_restriction_leaves_its_trail<S>(store: &S)
where
    S: RestrictionStore + AuditStore + ?Sized,
{
    let hour = time::Duration::HOUR;
    let plain = new_restriction("r1", "ads.targeting", RestrictionBasis::Restriction);
    let id = restrict(store, &plain).await;
    let mut tx = store.begin().await.expect("begin");
    store
        .schedule_lift(
            tx.as_mut(),
            id,
            "dispute resolved",
            t0() + time::Duration::DAY,
            t0() + hour,
        )
        .await
        .expect("schedule")
        .expect("in force");
    store.commit(tx).await.expect("commit");
    let mut tx = store.begin().await.expect("begin");
    store
        .restrict(
            tx.as_mut(),
            &new_restriction("r1", "ads.targeting", RestrictionBasis::Objection),
            t0() + hour * 2,
        )
        .await
        .expect("object");
    store.commit(tx).await.expect("commit");
    let mut tx = store.begin().await.expect("begin");
    store
        .lift(tx.as_mut(), id, "objection upheld", t0() + hour * 3)
        .await
        .expect("lift")
        .expect("in force");
    store.commit(tx).await.expect("commit");

    let events = store.restriction_audit(id).await.expect("audit");
    assert!(events.iter().all(|e| e.job.is_none()), "no job: {events:?}");
    assert!(events.iter().all(|e| e.tenant == TenantId::default()));
    let purpose = plain.purpose.clone();
    let mut got: Vec<_> = events
        .iter()
        .map(|e| (e.at, serde_json::to_string(&e.action).expect("serializes")))
        .collect();
    got.sort();
    assert_eq!(
        got,
        expected(vec![
            (
                t0(),
                AuditAction::RestrictionCreated {
                    restriction: id,
                    purpose: purpose.clone(),
                    basis: RestrictionBasis::Restriction,
                },
            ),
            (
                t0() + hour,
                AuditAction::RestrictionLiftScheduled {
                    restriction: id,
                    purpose: purpose.clone(),
                    due: t0() + time::Duration::DAY,
                },
            ),
            (
                t0() + hour * 2,
                AuditAction::RestrictionUpgraded {
                    restriction: id,
                    purpose: purpose.clone(),
                    basis: RestrictionBasis::Objection,
                },
            ),
            (
                t0() + hour * 3,
                AuditAction::RestrictionLifted {
                    restriction: id,
                    purpose,
                },
            ),
        ])
    );
    assert_eq!(
        store
            .restriction_audit(RestrictionId::new())
            .await
            .expect("audit"),
        Vec::new()
    );
}

/// Each write of one transaction leaves its own event, at its own time.
pub async fn one_transaction_leaves_each_write_in_the_trail<S>(store: &S)
where
    S: RestrictionStore + AuditStore + ?Sized,
{
    let hour = time::Duration::HOUR;
    let plain = new_restriction("r2", "ads.targeting", RestrictionBasis::Restriction);
    let mut tx = store.begin().await.expect("begin");
    let id = store
        .restrict(tx.as_mut(), &plain, t0())
        .await
        .expect("restrict");
    store
        .schedule_lift(
            tx.as_mut(),
            id,
            "dispute resolved",
            t0() + time::Duration::DAY,
            t0() + hour,
        )
        .await
        .expect("schedule")
        .expect("in force");
    store
        .lift(tx.as_mut(), id, "consent renewed", t0() + hour * 2)
        .await
        .expect("lift")
        .expect("in force");
    store.commit(tx).await.expect("commit");

    let purpose = plain.purpose.clone();
    let mut got: Vec<_> = store
        .restriction_audit(id)
        .await
        .expect("audit")
        .iter()
        .map(|e| (e.at, serde_json::to_string(&e.action).expect("serializes")))
        .collect();
    got.sort();
    assert_eq!(
        got,
        expected(vec![
            (
                t0(),
                AuditAction::RestrictionCreated {
                    restriction: id,
                    purpose: purpose.clone(),
                    basis: RestrictionBasis::Restriction,
                },
            ),
            (
                t0() + hour,
                AuditAction::RestrictionLiftScheduled {
                    restriction: id,
                    purpose: purpose.clone(),
                    due: t0() + time::Duration::DAY,
                },
            ),
            (
                t0() + hour * 2,
                AuditAction::RestrictionLifted {
                    restriction: id,
                    purpose,
                },
            ),
        ])
    );
}

fn endpoint(id: &str) -> EndpointId {
    EndpointId::new(id).expect("a valid endpoint id")
}

async fn lock<S: EventOutbox + ?Sized>(store: &S, id: &str) -> Box<dyn EndpointCursor> {
    store
        .lock_endpoint(&endpoint(id))
        .await
        .expect("lock")
        .expect("no other cursor holds the endpoint")
}

/// The next events, waiting a little for transactions elsewhere (on Postgres, of other tests
/// on the same server) that hold back what the outbox may hand out.
async fn next_events(cursor: &mut dyn EndpointCursor, at_least: usize) -> Vec<OutboxEvent> {
    let mut events = Vec::new();
    for _ in 0..50 {
        events = cursor.next(100).await.expect("next");
        if events.len() >= at_least {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    events
}

/// A consumer seen for the first time is sent what is recorded from then on, never missing an
/// event, and a cursor that moved past an event does not hand it out again.
///
/// A store may also hand a new consumer events committed just before it was first seen (on
/// Postgres, while an older transaction elsewhere was still running), but nothing older.
pub async fn a_new_endpoint_starts_after_existing_events<S>(store: &S)
where
    S: JobStore + EventOutbox + ?Sized,
{
    let before = new_job(JobKind::Export, "s1", None);
    let before_id = before.id;
    store.create_job(before, t0()).await.expect("create");
    let cursor = lock(store, "crm").await;
    cursor.commit().await.expect("commit");

    let job = new_job(JobKind::Erase, "s2", None);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create");
    let mut cursor = lock(store, "crm").await;
    let mut events = Vec::new();
    for _ in 0..50 {
        events = cursor.next(100).await.expect("next");
        if events.iter().any(|e| e.event.job == Some(id)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let created: Vec<JobId> = events.iter().filter_map(|e| e.event.job).collect();
    assert_eq!(
        created.last(),
        Some(&id),
        "the later job is sent: {events:?}"
    );
    assert!(
        created.iter().all(|job| *job == id || *job == before_id),
        "nothing else is sent: {events:?}"
    );
    assert!(
        events.windows(2).all(|w| w[0].position < w[1].position),
        "in order"
    );
    let last = events.last().expect("an event").position;
    cursor.advance(last).await.expect("advance");
    cursor.commit().await.expect("commit");

    let mut cursor = lock(store, "crm").await;
    assert_eq!(
        cursor.next(100).await.expect("next"),
        Vec::new(),
        "moved past"
    );
    cursor.commit().await.expect("commit");
}

/// One cursor per endpoint at a time; another endpoint is independent.
pub async fn an_endpoint_is_held_by_one_cursor<S: EventOutbox + ?Sized>(store: &S) {
    let first = lock(store, "crm").await;
    assert!(
        store
            .lock_endpoint(&endpoint("crm"))
            .await
            .expect("lock")
            .is_none(),
        "a held endpoint is not handed out twice"
    );
    let other = lock(store, "billing").await;
    first.commit().await.expect("commit");
    let again = lock(store, "crm").await;
    again.commit().await.expect("commit");
    other.commit().await.expect("commit");
}

/// A deferred delivery comes due at its time, a given-up one never does, and a delivered one
/// is gone.
pub async fn deferred_deliveries_come_due_and_settle<S>(store: &S)
where
    S: JobStore + EventOutbox + ?Sized,
{
    let cursor = lock(store, "crm").await;
    cursor.commit().await.expect("commit");
    store
        .create_job(new_job(JobKind::Export, "s1", None), t0())
        .await
        .expect("create");
    let mut cursor = lock(store, "crm").await;
    let events = next_events(cursor.as_mut(), 1).await;
    assert_eq!(events.len(), 1);
    let seq = events[0].event.seq;
    let soon = t0() + Duration::from_secs(10);
    cursor
        .defer(seq, 1, Some(soon), "status 503")
        .await
        .expect("defer");
    cursor.advance(events[0].position).await.expect("advance");
    assert_eq!(cursor.due(t0(), 10).await.expect("due"), Vec::new());
    let due = cursor.due(soon, 10).await.expect("due");
    assert_eq!(due.len(), 1);
    assert_eq!(due[0].event, events[0].event);
    assert_eq!(due[0].attempts, 1);

    cursor.defer(seq, 2, None, "gave up").await.expect("defer");
    let much_later = t0() + Duration::from_hours(24);
    assert_eq!(
        cursor.due(much_later, 10).await.expect("due"),
        Vec::new(),
        "a given-up delivery is not retried"
    );
    cursor
        .defer(seq, 3, Some(soon), "again")
        .await
        .expect("defer");
    assert_eq!(cursor.due(soon, 10).await.expect("due").len(), 1);
    cursor.delivered(seq).await.expect("delivered");
    assert_eq!(cursor.due(much_later, 10).await.expect("due"), Vec::new());
    cursor.commit().await.expect("commit");
}

fn catalog_spec(version: u32) -> SectionSpec {
    let mut spec = SectionSpec::new(
        "orders",
        version,
        SectionInfo::new("orders", "contract", "10 years", "none"),
        ExportPolicy::Exported,
        ErasePolicy::Explicit,
    )
    .expect("a valid section name");
    spec.erasable = true;
    spec
}

fn registration(version: u32, owner: &str) -> Registration {
    Registration::new(
        catalog_spec(version),
        owner,
        Protocol::new(1, 0),
        "conformance",
    )
}

/// A registration creates the section, a later one refreshes it and keeps its first time, and
/// the catalog lists it.
pub async fn a_section_registers_and_refreshes<S>(store: &S)
where
    S: SectionCatalog,
{
    let first = store
        .register(registration(1, "billing"), t0())
        .await
        .expect("register")
        .expect("a new section is accepted");
    assert_eq!(first.registered_at, t0());
    let later = t0() + Duration::from_secs(60);
    let mut next = registration(1, "billing");
    next.spec.info = SectionInfo::new("orders and refunds", "contract", "10 years", "none");
    "conformance/2".clone_into(&mut next.sdk);
    let refreshed = store
        .register(next, later)
        .await
        .expect("register")
        .expect("a compatible change at the same version is accepted");
    assert_eq!(
        refreshed.registered_at,
        t0(),
        "the first registration time is kept"
    );
    assert_eq!(refreshed.last_seen, later);
    let listed = store.sections().await.expect("sections");
    assert_eq!(
        listed,
        vec![refreshed],
        "the catalog holds the last registration"
    );
}

/// Another owner, a lower version, and a policy change at the same version are refused and
/// change nothing.
pub async fn a_registration_is_refused_by_owner_and_version<S>(store: &S)
where
    S: SectionCatalog,
{
    let entry = store
        .register(registration(2, "billing"), t0())
        .await
        .expect("register")
        .expect("accepted");
    let later = t0() + Duration::from_secs(60);
    let refused = |r: Result<Result<CatalogEntry, RegisterRefusal>, StoreError>| {
        r.expect("register").expect_err("refused")
    };
    assert_eq!(
        refused(store.register(registration(2, "crm"), later).await),
        RegisterRefusal::OtherOwner
    );
    assert_eq!(
        refused(store.register(registration(1, "billing"), later).await),
        RegisterRefusal::OlderVersion { current: 2 }
    );
    let mut cascade = registration(2, "billing");
    cascade.spec.erase_policy = ErasePolicy::Cascade;
    assert_eq!(
        refused(store.register(cascade.clone(), later).await),
        RegisterRefusal::Incompatible { version: 2 }
    );
    assert_eq!(
        store.sections().await.expect("sections"),
        vec![entry],
        "a refusal writes nothing"
    );
    cascade.spec.version = 3;
    let upgraded = store
        .register(cascade, later)
        .await
        .expect("register")
        .expect("a new version may change the policy");
    assert_eq!(upgraded.spec.erase_policy, ErasePolicy::Cascade);
}

/// A section unseen past the cutoff is marked gone once; claiming or registering again brings
/// it back. Only its owner's claims count.
pub async fn an_unseen_section_goes_and_comes_back<S>(store: &S)
where
    S: SectionCatalog,
{
    store
        .register(registration(1, "billing"), t0())
        .await
        .expect("register")
        .expect("accepted");
    let cutoff = t0() + Duration::from_secs(1);
    let now = t0() + Duration::from_secs(600);
    assert_eq!(
        store.mark_gone(cutoff, now).await.expect("mark gone"),
        vec!["orders".to_owned()]
    );
    assert!(
        store
            .mark_gone(cutoff, now)
            .await
            .expect("mark gone")
            .is_empty(),
        "a gone section is not marked twice"
    );
    let gone = store.sections().await.expect("sections");
    assert_eq!(gone[0].gone_at, Some(now));
    assert!(
        !store.seen("orders", "crm", now).await.expect("seen"),
        "only the owner counts"
    );
    assert!(
        !store.seen("refunds", "billing", now).await.expect("seen"),
        "unknown section"
    );
    let back = now + Duration::from_secs(1);
    assert!(store.seen("orders", "billing", back).await.expect("seen"));
    let live = store.sections().await.expect("sections");
    assert!(live[0].is_live(), "a claim brings it back");
    assert_eq!(live[0].last_seen, back);
    assert!(
        store
            .mark_gone(back, back)
            .await
            .expect("mark gone")
            .is_empty(),
        "seen at the cutoff is not unseen"
    );
}

fn new_hold(subject_id: &str, sections: Option<&[&str]>) -> NewHold {
    let mut hold = NewHold::new(
        subject(subject_id),
        HoldBasis::LegalObligation,
        "  invoices are kept for ten years  ",
    );
    hold.sections = sections.map(|names| names.iter().map(|&n| n.to_owned()).collect());
    hold.external_ref = Some("case-1".to_owned());
    hold
}

async fn place<S: LegalHoldStore + ?Sized>(store: &S, new: &NewHold, at: OffsetDateTime) -> HoldId {
    let mut tx = store.begin_holds().await.expect("begin");
    let id = store.place_hold(tx.as_mut(), new, at).await.expect("place");
    store.commit_holds(tx).await.expect("commit");
    id
}

/// A hold keeps data from when it is committed until its end passes, and only for its own
/// subject and tenant.
pub async fn a_hold_keeps_data_until_its_end<S: LegalHoldStore + ?Sized>(store: &S) {
    let ends = t0() + time::Duration::days(10);
    let open = place(store, &new_hold("s1", None), t0()).await;
    let fixed = place(
        store,
        &{
            let mut v = new_hold("s1", Some(&["invoices"]));
            v.until = Some(ends);
            v
        },
        t0(),
    )
    .await;
    let ids = |holds: Vec<tabula_core::LegalHold>| holds.iter().map(|h| h.id).collect::<Vec<_>>();
    let active = store
        .active_holds(&subject("s1"), t0())
        .await
        .expect("active");
    assert_eq!(ids(active.clone()), vec![open, fixed], "oldest first");
    assert_eq!(
        active[0].reason, "invoices are kept for ten years",
        "the reason is trimmed"
    );
    assert_eq!(active[0].placed_at, t0());
    assert_eq!(active[1].sections, Some(["invoices".to_owned()].into()));
    assert_eq!(
        ids(store
            .active_holds(&subject("s1"), ends)
            .await
            .expect("active")),
        vec![open],
        "a hold past its end keeps nothing"
    );
    assert!(
        store
            .active_holds(&subject("s2"), t0())
            .await
            .expect("active")
            .is_empty(),
        "another subject's holds"
    );
    let other_tenant =
        SubjectRef::in_tenant(TenantId::new("other").expect("tenant"), "s1").expect("subject");
    assert!(
        store
            .active_holds(&other_tenant, t0())
            .await
            .expect("active")
            .is_empty(),
        "another tenant's holds"
    );

    let mut tx = store.begin_holds().await.expect("begin");
    store
        .place_hold(tx.as_mut(), &new_hold("s3", None), t0())
        .await
        .expect("place");
    drop(tx);
    assert!(
        store
            .active_holds(&subject("s3"), t0())
            .await
            .expect("active")
            .is_empty(),
        "an uncommitted hold keeps nothing"
    );
}

/// A hold is released once, with its note, and stays on record; a bad note or end is refused.
pub async fn a_hold_is_released_once<S: LegalHoldStore + ?Sized>(store: &S) {
    let ends = t0() + time::Duration::days(10);
    let open = place(store, &new_hold("s1", None), t0()).await;
    let fixed = place(
        store,
        &{
            let mut v = new_hold("s1", Some(&["invoices"]));
            v.until = Some(ends);
            v
        },
        t0(),
    )
    .await;
    let ids = |holds: Vec<tabula_core::LegalHold>| holds.iter().map(|h| h.id).collect::<Vec<_>>();
    let later = t0() + time::Duration::days(1);
    let mut tx = store.begin_holds().await.expect("begin");
    let released = store
        .release_hold(tx.as_mut(), open, " case closed ", later)
        .await
        .expect("release")
        .expect("an active hold is released");
    assert_eq!(released.released_at, Some(later));
    assert_eq!(released.release_note.as_deref(), Some("case closed"));
    assert_eq!(
        store
            .release_hold(tx.as_mut(), open, "again", later)
            .await
            .expect("release"),
        None,
        "a hold is released once"
    );
    store.commit_holds(tx).await.expect("commit");
    assert_eq!(
        ids(store
            .active_holds(&subject("s1"), later)
            .await
            .expect("active")),
        vec![fixed]
    );
    let kept = store
        .hold(open)
        .await
        .expect("hold")
        .expect("a released hold is kept");
    assert_eq!(kept.released_at, Some(later));
    assert_eq!(store.hold(HoldId::new()).await.expect("hold"), None);

    let mut tx = store.begin_holds().await.expect("begin");
    assert!(matches!(
        store
            .place_hold(
                tx.as_mut(),
                &{
                    let mut v = new_hold("s1", None);
                    v.until = Some(t0());
                    v
                },
                t0()
            )
            .await,
        Err(StoreError::Corrupt(_))
    ));
    assert!(matches!(
        store.release_hold(tx.as_mut(), fixed, " ", later).await,
        Err(StoreError::Corrupt(_))
    ));
}

/// The exemptions an erasure records replace an earlier attempt's, each is in the job's trail,
/// and an attempt that lost its lease records nothing.
pub async fn exemptions_replace_and_leave_a_trail<S>(store: &S)
where
    S: JobStore + AuditStore + LegalHoldStore + ?Sized,
{
    let created = new_job(JobKind::Erase, "s1", None);
    let job = created.id;
    store.create_job(created, t0()).await.expect("create");
    let hold = place(store, &new_hold("s1", Some(&["invoices", "orders"])), t0()).await;
    let exemption = |section: &str| Exemption {
        section: section.to_owned(),
        hold,
        basis: HoldBasis::LegalObligation,
    };
    let first = claim(store, t0()).await;
    assert!(
        store
            .record_exemptions(
                first.id,
                first.lease,
                &[exemption("orders"), exemption("invoices")],
                t0()
            )
            .await
            .expect("record")
    );
    // The lease expires and another attempt takes the plan over.
    let later = t0() + time::Duration::minutes(1);
    store.reap(later).await.expect("reap");
    let second = claim(store, later).await;
    assert_eq!(second.id, first.id);
    assert!(
        store
            .record_exemptions(second.id, second.lease, &[exemption("invoices")], later)
            .await
            .expect("record again")
    );
    assert!(
        !store
            .record_exemptions(first.id, first.lease, &[exemption("orders")], later)
            .await
            .expect("stale record"),
        "the lost lease records nothing"
    );
    assert_eq!(
        store.exemptions(job).await.expect("exemptions"),
        vec![exemption("invoices")],
        "the current attempt's exemptions"
    );
    assert_eq!(
        store.exemptions(JobId::new()).await.expect("exemptions"),
        Vec::new(),
        "no exemptions for an unknown job"
    );
    assert!(
        !store
            .record_exemptions(TaskId::new(), LeaseId::new(), &[], t0())
            .await
            .expect("unknown task"),
        "an unknown task records nothing"
    );

    let exempted = |section: &str| AuditAction::SectionExempted {
        section: section.to_owned(),
        hold,
        basis: HoldBasis::LegalObligation,
    };
    let events = vec![
        (
            t0(),
            AuditAction::JobCreated {
                kind: JobKind::Erase,
                deadline: None,
                region: None,
            },
        ),
        (
            t0(),
            AuditAction::JobStatus {
                kind: Some(JobKind::Erase),
                from: JobStatus::Queued,
                to: JobStatus::Running,
                error: None,
            },
        ),
        (t0(), exempted("invoices")),
        (t0(), exempted("orders")),
        (later, exempted("invoices")),
    ];
    assert_eq!(trail(store, job).await, expected(events));
}

fn recipient(id: &str) -> RecipientId {
    RecipientId::new(id).expect("a valid recipient")
}

fn new_rectification(subject_id: &str) -> NewRectification {
    let mut rectification = NewRectification::new(
        subject(subject_id),
        ["profile".to_owned()].into(),
        " corrected the postal address ",
    );
    rectification.external_ref = Some("ticket-1".to_owned());
    rectification
}

async fn record<S: RectificationStore + ?Sized>(
    store: &S,
    subject_id: &str,
    at: OffsetDateTime,
) -> RectificationId {
    let mut tx = store.begin_notices().await.expect("begin");
    let id = store
        .record_rectification(tx.as_mut(), &new_rectification(subject_id), at)
        .await
        .expect("record");
    store.commit_notices(tx).await.expect("commit");
    id
}

/// A rectification is recorded once committed, with its note trimmed, and listed per subject,
/// oldest first; one without sections is refused.
pub async fn a_rectification_is_recorded_per_subject<S: RectificationStore + ?Sized>(store: &S) {
    let later = t0() + time::Duration::hours(1);
    let first = record(store, "s1", t0()).await;
    let second = record(store, "s1", later).await;
    record(store, "s2", later).await;
    let mut tx = store.begin_notices().await.expect("begin");
    store
        .record_rectification(tx.as_mut(), &new_rectification("s3"), t0())
        .await
        .expect("record");
    let empty = {
        let mut v = new_rectification("s1");
        v.sections = std::collections::BTreeSet::new();
        v
    };
    assert!(matches!(
        store.record_rectification(tx.as_mut(), &empty, t0()).await,
        Err(StoreError::Corrupt(_))
    ));
    drop(tx);
    assert_eq!(
        store
            .rectifications_for(&subject("s3"))
            .await
            .expect("list"),
        Vec::new(),
        "an uncommitted rectification is not recorded"
    );
    let recorded = store
        .rectification(first)
        .await
        .expect("get")
        .expect("recorded");
    assert_eq!(
        recorded.note, "corrected the postal address",
        "the note is trimmed"
    );
    assert_eq!(recorded.recorded_at, t0());
    let ids: Vec<RectificationId> = store
        .rectifications_for(&subject("s1"))
        .await
        .expect("list")
        .iter()
        .map(|r| r.id)
        .collect();
    assert_eq!(ids, vec![first, second], "oldest first, one subject");
}

/// Forgetting a subject deletes its rectifications; their notices stay. A notice can be asked
/// for in the transaction that records its rectification.
pub async fn a_forgotten_subjects_rectifications_are_deleted<S>(store: &S)
where
    S: JobStore + RectificationStore + ?Sized,
{
    let mut tx = store.begin_notices().await.expect("begin");
    let first = store
        .record_rectification(tx.as_mut(), &new_rectification("s1"), t0())
        .await
        .expect("record");
    let owed = store
        .require_notices(
            tx.as_mut(),
            NoticeCause::Rectification(first),
            &[recipient("crm")],
            t0(),
        )
        .await
        .expect("notices for a rectification recorded in the same transaction");
    store.commit_notices(tx).await.expect("commit");
    record(store, "s2", t0()).await;

    let finalize = at_finalize(store, "s1").await;
    let mut tx = store.begin().await.expect("begin");
    store
        .forget_subject(tx.as_mut(), &subject("s1"))
        .await
        .expect("forget");
    store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, t0())
        .await
        .expect("finalize");
    store.commit(tx).await.expect("commit");
    assert_eq!(
        store
            .rectifications_for(&subject("s1"))
            .await
            .expect("list"),
        Vec::new(),
        "a forgotten subject's rectifications are deleted"
    );
    assert_eq!(store.rectification(first).await.expect("get"), None);
    assert_eq!(
        store
            .rectifications_for(&subject("s2"))
            .await
            .expect("list")
            .len(),
        1
    );
    let notices = store
        .notices_for(NoticeCause::Rectification(first))
        .await
        .expect("notices");
    assert_eq!(
        notices.iter().map(|n| n.id).collect::<Vec<_>>(),
        owed,
        "a notice outlives its rectification"
    );
}

/// A recipient is owed one notice per cause, for a cause the store holds; open notices are
/// paged per tenant.
pub async fn a_notice_is_owed_once_per_cause<S>(store: &S)
where
    S: JobStore + RectificationStore + ?Sized,
{
    let created = new_job(JobKind::Erase, "s1", None);
    let cause = NoticeCause::Erasure(created.id);
    store.create_job(created, t0()).await.expect("create");
    let export = new_job(JobKind::Export, "s2", None);
    let export_id = export.id;
    store.create_job(export, t0()).await.expect("create");
    let mut tx = store.begin_notices().await.expect("begin");
    let ids = store
        .require_notices(
            tx.as_mut(),
            cause,
            &[recipient("crm"), recipient("ads")],
            t0(),
        )
        .await
        .expect("require");
    let again = store
        .require_notices(tx.as_mut(), cause, &[recipient("ads")], t0())
        .await
        .expect("require again");
    assert_eq!(
        again,
        vec![ids[1]],
        "a recipient keeps the notice it is owed"
    );
    for bad in [
        NoticeCause::Erasure(export_id),
        NoticeCause::Erasure(JobId::new()),
        NoticeCause::Restriction(RestrictionId::new()),
        NoticeCause::Rectification(RectificationId::new()),
    ] {
        assert!(
            matches!(
                store
                    .require_notices(tx.as_mut(), bad, &[recipient("crm")], t0())
                    .await,
                Err(StoreError::Corrupt(_))
            ),
            "{bad:?}"
        );
    }
    assert!(matches!(
        store
            .require_notices(tx.as_mut(), cause, &[recipient("x"), recipient("x")], t0())
            .await,
        Err(StoreError::Corrupt(_))
    ));
    store.commit_notices(tx).await.expect("commit");

    let tenant = TenantId::default();
    let page = store.pending_notices(&tenant, None, 1).await.expect("page");
    assert_eq!(page.len(), 1);
    let rest = store
        .pending_notices(&tenant, Some(page[0].id), 10)
        .await
        .expect("page");
    let mut open: Vec<NoticeId> = page.iter().chain(&rest).map(|n| n.id).collect();
    open.sort();
    let mut expected_open = ids;
    expected_open.sort();
    assert_eq!(open, expected_open, "every open notice once");
    let other = TenantId::new("other").expect("tenant");
    assert_eq!(
        store.pending_notices(&other, None, 10).await.expect("page"),
        Vec::new()
    );
    assert!(matches!(
        store.pending_notices(&tenant, None, 0).await,
        Err(StoreError::Corrupt(_))
    ));
}

/// A notice settles once, with a note when it was not sent, and an erasure's notices are in
/// its trail.
pub async fn a_notice_is_settled_once_and_audited<S>(store: &S)
where
    S: JobStore + AuditStore + RectificationStore + ?Sized,
{
    let created = new_job(JobKind::Erase, "s1", None);
    let job = created.id;
    let cause = NoticeCause::Erasure(job);
    store.create_job(created, t0()).await.expect("create");
    let mut tx = store.begin_notices().await.expect("begin");
    let ids = store
        .require_notices(
            tx.as_mut(),
            cause,
            &[recipient("crm"), recipient("ads")],
            t0(),
        )
        .await
        .expect("require");
    store.commit_notices(tx).await.expect("commit");

    let later = t0() + time::Duration::minutes(5);
    let mut tx = store.begin_notices().await.expect("begin");
    assert!(matches!(
        store
            .settle_notice(tx.as_mut(), ids[1], NoticeOutcome::Impossible, None, later)
            .await,
        Err(StoreError::Corrupt(_))
    ));
    let settled = store
        .settle_notice(tx.as_mut(), ids[0], NoticeOutcome::Notified, None, later)
        .await
        .expect("settle")
        .expect("an open notice settles");
    assert_eq!(settled.settled, Some((later, NoticeOutcome::Notified)));
    assert_eq!(
        store
            .settle_notice(tx.as_mut(), ids[0], NoticeOutcome::Notified, None, later)
            .await
            .expect("settle"),
        None,
        "a notice settles once"
    );
    let effort = NoticeOutcome::DisproportionateEffort;
    store
        .settle_notice(
            tx.as_mut(),
            ids[1],
            effort,
            Some(" the API is gone "),
            later,
        )
        .await
        .expect("settle")
        .expect("settled");
    store.commit_notices(tx).await.expect("commit");
    let notices = store.notices_for(cause).await.expect("notices");
    let gone = notices.iter().find(|n| n.id == ids[1]).expect("listed");
    assert_eq!(gone.settle_note.as_deref(), Some("the API is gone"));

    let required = |notice: NoticeId, name: &str| AuditAction::NoticeRequired {
        notice,
        recipient: recipient(name),
        cause,
    };
    let settled = |notice: NoticeId, name: &str, outcome| AuditAction::NoticeSettled {
        notice,
        recipient: recipient(name),
        outcome,
    };
    let events = vec![
        (
            t0(),
            AuditAction::JobCreated {
                kind: JobKind::Erase,
                deadline: None,
                region: None,
            },
        ),
        (t0(), required(ids[0], "crm")),
        (t0(), required(ids[1], "ads")),
        (later, settled(ids[0], "crm", NoticeOutcome::Notified)),
        (later, settled(ids[1], "ads", effort)),
    ];
    assert_eq!(trail(store, job).await, expected(events));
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
            a_long_failure_message_is_cut,
            a_plan_records_resolved_identifiers,
            every_claim_carries_the_jobs_region,
            identifiers_from_a_later_task_are_refused,
            a_finalize_transaction_needs_its_task,
            the_ledger_lists_in_order_and_sweeps,
            a_dropped_transaction_records_no_erasure,
            a_deadline_extends_once_within_its_limit,
            a_deadline_extension_needs_an_open_job_with_a_deadline,
            due_jobs_are_listed_soonest_first,
            a_subjects_jobs_are_listed_newest_first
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
/// [`stores`](crate::stores).
///
/// The store must also implement [`RestrictionFeed`](tabula_core::RestrictionFeed). The argument
/// is an expression, evaluated once per test, that yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! restriction_store_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            restricting_twice_keeps_one_restriction,
            a_lift_ends_a_restriction_once,
            an_uncommitted_restriction_is_not_in_force,
            a_scheduled_lift_waits_until_due,
            due_lifts_come_in_batches,
            an_objection_withdraws_a_scheduled_lift,
            a_lift_and_a_new_restriction_commit_together,
            restrictions_are_kept_per_tenant,
            restriction_lookups_are_paged,
            the_feed_hands_out_each_change_once
        );
    };
}

/// Generates a `#[tokio::test]` per check in [`stores`](crate::stores) on recorded blob stores.
///
/// The checks cover the blob store recorded with parts and artifacts. The store must implement
/// [`JobStore`], [`ArtifactStore`] and [`TicketStore`]. The argument is an expression, evaluated
/// once per test, that yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! blob_record_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            a_part_keeps_its_store,
            an_artifact_keeps_its_store,
            an_artifact_keeps_its_format_and_offers_its_key,
            ended_jobs_are_pruned_once_swept_and_purged,
            a_failed_erasure_is_never_pruned,
            orphans_are_judged_per_store,
            a_volume_shows_its_details,
            purged_volumes_are_no_longer_offered
        );
    };
}

/// Generates a `#[tokio::test]` per [`AuditStore`](tabula_core::AuditStore) check in
/// [`stores`](crate::stores).
///
/// The store must implement [`JobStore`], [`ArtifactStore`],
/// [`TicketStore`], [`RestrictionStore`] and [`AuditStore`]. The argument is an expression, evaluated once per test,
/// that yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! audit_store_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            an_export_leaves_its_trail,
            an_erasure_leaves_its_trail,
            an_extension_and_a_failure_are_recorded,
            the_trail_sweeps_by_time,
            a_restriction_leaves_its_trail,
            one_transaction_leaves_each_write_in_the_trail,
            a_requested_purge_is_audited
        );
    };
}

/// Generates a `#[tokio::test]` per [`EventOutbox`](tabula_core::EventOutbox) check in
/// [`stores`](crate::stores).
///
/// The store must implement [`JobStore`] and [`EventOutbox`]. The argument is an expression,
/// evaluated once per test, that yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! event_outbox_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            a_new_endpoint_starts_after_existing_events,
            an_endpoint_is_held_by_one_cursor,
            deferred_deliveries_come_due_and_settle
        );
    };
}

/// Generates a `#[tokio::test]` per [`SectionCatalog`](tabula_core::SectionCatalog) check in
/// [`stores`](crate::stores).
///
/// The argument is an expression, evaluated once per test, that yields a fresh, empty store; it
/// may `.await`.
#[macro_export]
macro_rules! section_catalog_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            a_section_registers_and_refreshes,
            a_registration_is_refused_by_owner_and_version,
            an_unseen_section_goes_and_comes_back
        );
    };
}

/// Generates a `#[tokio::test]` per [`LegalHoldStore`](tabula_core::LegalHoldStore) check in
/// [`stores`](crate::stores).
///
/// The store must also implement [`JobStore`] and [`AuditStore`]. The argument is an expression,
/// evaluated once per test, that yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! legal_hold_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            a_hold_keeps_data_until_its_end,
            a_hold_is_released_once,
            exemptions_replace_and_leave_a_trail
        );
    };
}

/// Generates a `#[tokio::test]` per [`RectificationStore`](tabula_core::RectificationStore)
/// check in [`stores`](crate::stores).
///
/// The store must also implement [`JobStore`] and [`AuditStore`]. The argument is an expression,
/// evaluated once per test, that yields a fresh, empty store; it may `.await`.
#[macro_export]
macro_rules! rectification_conformance {
    ($fresh:expr) => {
        $crate::job_store_conformance!(@each $fresh;
            a_rectification_is_recorded_per_subject,
            a_forgotten_subjects_rectifications_are_deleted,
            a_notice_is_owed_once_per_cause,
            a_notice_is_settled_once_and_audited
        );
    };
}
