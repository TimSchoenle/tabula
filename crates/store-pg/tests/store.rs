//! Integration tests for the Postgres job store. Needs Docker.
#![cfg(feature = "integration")]

mod support;

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use sqlx::PgPool;
use tabula_core::{
    BLOB_SWEEPS, BlobSweep, ClaimedTask, Completion, CreateOutcome, FailureKind, Heartbeat, JobId,
    JobKind, JobStatus, JobStore, NewJob, NewTask, Partition, ReapReport, Settle, StoreError,
    SubjectRef, TaskClass, TaskId, TaskPhase, TenantId, WorkerId, WorkerProfile, WrappedKey,
};
use tabula_core::{Namespace, SubjectIdentifiers, TicketStore};
use tabula_store_pg::{PgJobStore, PgStoreConfig};
use time::OffsetDateTime;

const LEASE: Duration = Duration::from_secs(30);

fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("valid timestamp")
}

fn class(name: &str) -> TaskClass {
    TaskClass::new(name).expect("valid class")
}

fn worker(name: &str) -> WorkerId {
    WorkerId::new(name).expect("valid worker id")
}

fn profile(classes: &[&str], max_task_cost: u64) -> WorkerProfile {
    WorkerProfile::new(
        classes.iter().map(|c| class(c)).collect(),
        NonZeroU32::MIN,
        max_task_cost,
        LEASE,
    )
}

fn control() -> WorkerProfile {
    profile(&["control"], u64::MAX >> 1)
}

fn new_job(kind: JobKind, max_attempts: u32) -> NewJob {
    {
        let mut v = NewJob::new(
            kind,
            Some(SubjectRef::new("subject-1").expect("valid subject")),
            "request-1".to_owned(),
            t0(),
            class("control"),
        );
        v.max_attempts = max_attempts;
        v
    }
}

fn store(pool: PgPool, cap: u32) -> PgJobStore {
    PgJobStore::new(pool, {
        let mut v = PgStoreConfig::default();
        v.max_in_flight_per_job = NonZeroU32::new(cap).expect("nonzero cap");
        v
    })
}

fn fan_out(phase: TaskPhase, costs: &[u64], task_class: &str) -> Vec<NewTask> {
    costs
        .iter()
        .enumerate()
        .map(|(i, cost)| NewTask {
            id: TaskId::new(),
            phase,
            class: class(task_class),
            section: Some("orders".to_owned()),
            partition: Some(Partition {
                bounds: serde_json::json!({ "n": i }),
                cost: *cost,
            }),
            seq: u32::try_from(i).expect("small index"),
            level: 0,
        })
        .collect()
}

async fn claim_plan(store: &PgJobStore, job: JobId) -> ClaimedTask {
    let plan = store
        .claim(&worker("planner"), &control(), t0())
        .await
        .expect("claim")
        .expect("plan task is queued");
    assert_eq!(plan.phase, TaskPhase::Plan);
    assert_eq!(plan.job_id, job);
    plan
}

/// Completes an export's plan with one section plan for `orders`, recording `part_key`, and
/// claims that section plan.
async fn plan_sections(
    store: &PgJobStore,
    plan: &ClaimedTask,
    part_key: Option<WrappedKey>,
) -> ClaimedTask {
    let mut next = fan_out(TaskPhase::SectionPlan, &[1], "control");
    next[0].partition = None;
    let settled = store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next,
                part_key,
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("complete plan");
    assert_eq!(settled, Settle::Applied);
    let section = store
        .claim(&worker("planner"), &control(), t0())
        .await
        .expect("claim")
        .expect("section plan is queued");
    assert_eq!(section.phase, TaskPhase::SectionPlan);
    assert_eq!(section.section.as_deref(), Some("orders"));
    section
}

/// Claims an export's plan and the section plan it fans out to: the task whose completion
/// enqueues the extracts.
async fn claim_section_plan(store: &PgJobStore, job: JobId) -> ClaimedTask {
    let plan = claim_plan(store, job).await;
    plan_sections(store, &plan, None).await
}

/// Creates a job of `kind` and completes its plan with one fan-out task per cost.
async fn job_with_tasks(
    store: &PgJobStore,
    kind: JobKind,
    max_attempts: u32,
    costs: &[u64],
    task_class: &str,
) -> JobId {
    let job = new_job(kind, max_attempts);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let (plan, phase) = match kind {
        JobKind::Export => (claim_section_plan(store, id).await, TaskPhase::Extract),
        JobKind::Erase => (claim_plan(store, id).await, TaskPhase::Erase),
    };
    let next = fan_out(phase, costs, task_class);
    let settled = store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next,
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("complete plan");
    assert_eq!(settled, Settle::Applied);
    id
}

async fn job_with_extracts(store: &PgJobStore, costs: &[u64], extract_class: &str) -> JobId {
    job_with_tasks(store, JobKind::Export, 3, costs, extract_class).await
}

async fn leased_count(pool: &PgPool, job: JobId) -> i64 {
    sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM tabula.tasks WHERE job_id = $1 AND status = 'leased'"#,
        job.as_uuid(),
    )
    .fetch_one(pool)
    .await
    .expect("count leased")
}

async fn phase_count(pool: &PgPool, job: JobId, phase: &str) -> i64 {
    sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM tabula.tasks WHERE job_id = $1 AND phase = $2"#,
        job.as_uuid(),
        phase,
    )
    .fetch_one(pool)
    .await
    .expect("count phase")
}

async fn task_status(pool: &PgPool, task: TaskId) -> String {
    sqlx::query_scalar!(
        "SELECT status FROM tabula.tasks WHERE id = $1",
        task.as_uuid()
    )
    .fetch_one(pool)
    .await
    .expect("task")
}

/// Checks the job's counters against its task rows. Drift here is how a stranded task shows:
/// `in_flight` stuck above the leased count blocks the job's claims forever.
async fn assert_counters(pool: &PgPool, job: JobId) {
    let row = sqlx::query!(
        r#"SELECT j.in_flight, j.tasks_total, j.tasks_done,
                  (SELECT count(*) FROM tabula.tasks t WHERE t.job_id = j.id AND t.status = 'leased') AS "leased!",
                  (SELECT count(*) FROM tabula.tasks t WHERE t.job_id = j.id) AS "total!",
                  (SELECT count(*) FROM tabula.tasks t WHERE t.job_id = j.id AND t.status = 'done') AS "done!"
           FROM tabula.jobs j WHERE j.id = $1"#,
        job.as_uuid(),
    )
    .fetch_one(pool)
    .await
    .expect("counters");
    assert_eq!(
        i64::from(row.in_flight),
        row.leased,
        "in_flight must equal leased tasks"
    );
    assert_eq!(
        row.tasks_total, row.total,
        "tasks_total must equal task rows"
    );
    assert_eq!(row.tasks_done, row.done, "tasks_done must equal done tasks");
}

#[tokio::test]
async fn two_workers_race_for_one_task_and_exactly_one_wins() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let (a, b) = (worker("a"), worker("b"));
    let (pa, pb) = (control(), control());
    let (ra, rb) = tokio::join!(store.claim(&a, &pa, t0()), store.claim(&b, &pb, t0()));
    let winners = [ra.expect("claim a"), rb.expect("claim b")]
        .into_iter()
        .flatten()
        .count();
    assert_eq!(winners, 1);
    assert_counters(&pool, id).await;
}

#[tokio::test]
async fn expired_lease_is_reaped_and_the_stale_owner_cannot_complete() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let (stale, fresh) = (worker("stale"), worker("fresh"));
    let first = store
        .claim(&stale, &control(), t0())
        .await
        .expect("claim")
        .expect("task available");
    assert_eq!(first.attempts, 1);

    let early = t0() + Duration::from_secs(10);
    assert_eq!(
        store.reap(early).await.expect("reap"),
        ReapReport::default()
    );
    assert!(
        store
            .claim(&fresh, &control(), early)
            .await
            .expect("claim")
            .is_none(),
        "a live lease must not be claimable"
    );

    let later = t0() + LEASE + Duration::from_secs(1);
    let reaped = store.reap(later).await.expect("reap");
    assert_eq!(reaped.requeued, 1);
    let second = store
        .claim(&fresh, &control(), later)
        .await
        .expect("claim")
        .expect("expired lease is claimable");
    assert_eq!(second.id, first.id);
    assert_eq!(second.attempts, 2);

    let stale_done = store
        .complete(first.id, first.lease, Completion::default(), later)
        .await
        .expect("complete");
    assert_eq!(stale_done, Settle::LeaseLost);
    let beat = store
        .heartbeat(first.id, first.lease, LEASE, later)
        .await
        .expect("heartbeat");
    assert_eq!(beat, Heartbeat::Lost);

    let fresh_done = store
        .complete(second.id, second.lease, Completion::default(), later)
        .await
        .expect("complete");
    assert_eq!(fresh_done, Settle::Applied);
    assert_counters(&pool, id).await;
}

/// Pins the shared-worker-id overwrite: ownership used to be the worker id, and one process runs
/// several slots under one id. A slot whose lease expired could then complete or fail the task
/// another slot of the same process had reclaimed, overwriting the newer attempt.
#[tokio::test]
async fn a_reclaim_under_the_same_worker_id_fences_the_old_lease() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let w = worker("one-process");
    let first = store
        .claim(&w, &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    let later = t0() + LEASE + Duration::from_secs(1);
    store.reap(later).await.expect("reap");
    let second = store
        .claim(&w, &control(), later)
        .await
        .expect("claim")
        .expect("task");
    assert_eq!(second.id, first.id);
    assert_ne!(second.lease, first.lease);

    for settled in [
        store
            .fail(
                first.id,
                first.lease,
                FailureKind::Transient,
                "late",
                None,
                later,
            )
            .await,
        store.release(first.id, first.lease, later).await,
        store
            .complete(first.id, first.lease, Completion::default(), later)
            .await,
    ] {
        assert_eq!(settled.expect("settle"), Settle::LeaseLost);
    }
    assert_eq!(task_status(&pool, second.id).await, "leased");
    assert_eq!(
        store
            .complete(second.id, second.lease, Completion::default(), later)
            .await
            .expect("complete"),
        Settle::Applied
    );
    assert_counters(&pool, id).await;
}

#[tokio::test]
async fn a_heartbeat_moves_the_lease_forward() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    store.create_job(job, t0()).await.expect("create job");
    let task = store
        .claim(&worker("w"), &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    let beat_at = t0() + Duration::from_secs(20);
    assert_eq!(
        store
            .heartbeat(task.id, task.lease, LEASE, beat_at)
            .await
            .expect("beat"),
        Heartbeat::Extended
    );
    // Past the original expiry, inside the extended one.
    let report = store
        .reap(t0() + LEASE + Duration::from_secs(5))
        .await
        .expect("reap");
    assert_eq!(report, ReapReport::default());
    assert_eq!(task_status(&pool, task.id).await, "leased");
}

#[tokio::test]
async fn a_worker_never_claims_a_task_above_its_max_cost() {
    let pool = support::fresh_pool().await;
    let store = store(pool, 8);
    job_with_extracts(&store, &[5_000], "extract.heavy").await;
    let small = profile(&["extract.heavy"], 100);
    let large = profile(&["extract.heavy"], 10_000);
    let none = store
        .claim(&worker("small"), &small, t0())
        .await
        .expect("claim");
    assert!(none.is_none());
    let some = store
        .claim(&worker("large"), &large, t0())
        .await
        .expect("claim");
    assert!(some.is_some());
}

/// Pins the one-claim-per-job bottleneck: the claim used to lock the job row with `SKIP LOCKED`,
/// so concurrent claims skipped every task of a job another claim was touching, and a large job
/// was worked one task at a time. Concurrent claims must fill the cap, and never exceed it.
#[tokio::test]
async fn concurrent_claims_fill_the_per_job_cap_exactly() {
    let pool = support::fresh_pool().await;
    let store = Arc::new(store(pool.clone(), 2));
    let job = job_with_extracts(&store, &[1; 6], "extract.light").await;
    let light = profile(&["extract.light"], 100);

    let claims = futures::future::join_all((0..6).map(|i| {
        let store = Arc::clone(&store);
        let light = light.clone();
        async move { store.claim(&worker(&format!("w{i}")), &light, t0()).await }
    }))
    .await;
    let claimed: Vec<ClaimedTask> = claims
        .into_iter()
        .filter_map(|r| r.expect("claim"))
        .collect();
    assert_eq!(
        claimed.len(),
        2,
        "claimed {} tasks with cap 2",
        claimed.len()
    );
    assert_eq!(leased_count(&pool, job).await, 2);
    assert_counters(&pool, job).await;

    assert!(
        store
            .claim(&worker("filler"), &light, t0())
            .await
            .expect("claim")
            .is_none()
    );
    store
        .complete(claimed[0].id, claimed[0].lease, Completion::default(), t0())
        .await
        .expect("complete");
    assert!(
        store
            .claim(&worker("next"), &light, t0())
            .await
            .expect("claim")
            .is_some()
    );
    assert_eq!(leased_count(&pool, job).await, 2);
    assert_counters(&pool, job).await;
}

/// Pins the double-enqueue race: when the last two extract tasks of a job complete at the same
/// time, each completion can see "no extract left" and enqueue its own assemble task, so the
/// export would be built twice. Exactly one assemble task must exist afterwards.
#[tokio::test]
async fn concurrent_last_completions_enqueue_exactly_one_assemble_task() {
    for _ in 0..10 {
        // A fresh database per round, so no round can claim another round's leftovers.
        let pool = support::fresh_pool().await;
        let store = store(pool.clone(), 8);
        let job = job_with_extracts(&store, &[1, 1], "extract.light").await;
        let light = profile(&["extract.light"], 100);
        let (a, b) = (worker("a"), worker("b"));
        let ta = store
            .claim(&a, &light, t0())
            .await
            .expect("claim")
            .expect("task");
        let tb = store
            .claim(&b, &light, t0())
            .await
            .expect("claim")
            .expect("task");
        assert_eq!(ta.job_id, job);
        assert_eq!(tb.job_id, job);
        let (ra, rb) = tokio::join!(
            store.complete(ta.id, ta.lease, Completion::default(), t0()),
            store.complete(tb.id, tb.lease, Completion::default(), t0()),
        );
        assert_eq!(ra.expect("complete a"), Settle::Applied);
        assert_eq!(rb.expect("complete b"), Settle::Applied);
        assert_eq!(phase_count(&pool, job, "assemble").await, 1);
        let assemble = store
            .claim(&worker("control"), &control(), t0())
            .await
            .expect("claim")
            .expect("assemble queued");
        assert_eq!(assemble.phase, TaskPhase::Assemble);
        store
            .complete(assemble.id, assemble.lease, Completion::default(), t0())
            .await
            .expect("complete assemble");
        let deliver = store
            .claim(&worker("control"), &control(), t0())
            .await
            .expect("claim")
            .expect("deliver queued");
        assert_eq!(deliver.phase, TaskPhase::Deliver);
        store
            .complete(deliver.id, deliver.lease, Completion::default(), t0())
            .await
            .expect("complete deliver");
        let record = store.job(job).await.expect("read job").expect("job exists");
        assert_eq!(record.status, JobStatus::Succeeded);
        assert_eq!(record.tasks_done, record.tasks_total);
        assert_counters(&pool, job).await;
    }
}

#[tokio::test]
async fn exhausting_max_attempts_fails_the_task_and_the_job() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Erase, 2);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let w = worker("w");

    let first = store
        .claim(&w, &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    let settled = store
        .fail(
            first.id,
            first.lease,
            FailureKind::Transient,
            "boom 1",
            None,
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(settled, Settle::Applied);
    let record = store.job(id).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Running);
    assert!(
        store
            .claim(&w, &control(), t0())
            .await
            .expect("claim")
            .is_none(),
        "the retry waits out its backoff"
    );

    let later = t0() + Duration::from_secs(60);
    let second = store
        .claim(&w, &control(), later)
        .await
        .expect("claim")
        .expect("retry");
    assert_eq!(second.attempts, 2);
    store
        .fail(
            second.id,
            second.lease,
            FailureKind::Transient,
            "boom 2",
            None,
            later,
        )
        .await
        .expect("fail");

    let record = store.job(id).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Failed);
    assert_eq!(record.error.as_deref(), Some("boom 2"));
    assert_eq!(task_status(&pool, second.id).await, "failed");
    assert_counters(&pool, id).await;
}

#[tokio::test]
async fn a_permanent_failure_fails_the_job_on_the_first_attempt() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 5);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let task = store
        .claim(&worker("w"), &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    store
        .fail(
            task.id,
            task.lease,
            FailureKind::Permanent,
            "bad partition",
            None,
            t0(),
        )
        .await
        .expect("fail");
    let record = store.job(id).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Failed);
    assert_counters(&pool, id).await;
}

#[tokio::test]
async fn a_lease_that_expires_on_its_last_attempt_fails_the_job_at_the_reap() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 1);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    store
        .claim(&worker("w"), &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    let report = store
        .reap(t0() + LEASE + Duration::from_secs(1))
        .await
        .expect("reap");
    assert_eq!(report.failed, 1);
    let record = store.job(id).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Failed);
    assert_counters(&pool, id).await;
}

#[tokio::test]
async fn cancelling_a_job_cancels_queued_tasks_and_stops_leased_ones_at_heartbeat() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = job_with_extracts(&store, &[1, 1], "extract.light").await;
    let light = profile(&["extract.light"], 100);
    let leased = store
        .claim(&worker("w"), &light, t0())
        .await
        .expect("claim")
        .expect("task");
    store.cancel_job(job, t0()).await.expect("cancel");

    assert!(
        store
            .claim(&worker("x"), &light, t0())
            .await
            .expect("claim")
            .is_none()
    );
    let beat = store
        .heartbeat(leased.id, leased.lease, LEASE, t0())
        .await
        .expect("heartbeat");
    assert_eq!(beat, Heartbeat::Cancelled);
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Cancelled);
    let open = sqlx::query_scalar!(
        r#"SELECT count(*) AS "n!" FROM tabula.tasks
           WHERE job_id = $1 AND status IN ('queued', 'leased')"#,
        job.as_uuid(),
    )
    .fetch_one(&pool)
    .await
    .expect("count");
    assert_eq!(open, 0);
    assert_counters(&pool, job).await;
}

/// Pins the stranded retry: `fail` and `release` used to requeue a task whose job had already
/// ended. The claim never takes tasks of an ended job, so the task stayed queued forever and the
/// job's counters drifted.
#[tokio::test]
async fn fail_and_release_after_the_job_ended_cancel_the_task() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = job_with_extracts(&store, &[1, 1], "extract.light").await;
    let light = profile(&["extract.light"], 100);
    let a = store
        .claim(&worker("a"), &light, t0())
        .await
        .expect("claim")
        .expect("task");
    let b = store
        .claim(&worker("b"), &light, t0())
        .await
        .expect("claim")
        .expect("task");
    store.cancel_job(job, t0()).await.expect("cancel");

    store
        .fail(a.id, a.lease, FailureKind::Transient, "late", None, t0())
        .await
        .expect("fail");
    store.release(b.id, b.lease, t0()).await.expect("release");
    assert_eq!(task_status(&pool, a.id).await, "cancelled");
    assert_eq!(task_status(&pool, b.id).await, "cancelled");
    assert_counters(&pool, job).await;
}

/// Pins the leaked slot: a leased task of an ended job used to stay leased for good once its
/// worker died, because the reclaim only looked at active jobs; `in_flight` never returned to 0.
#[tokio::test]
async fn the_reap_cancels_expired_leases_of_ended_jobs() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = job_with_extracts(&store, &[1], "extract.light").await;
    let light = profile(&["extract.light"], 100);
    store
        .claim(&worker("dead"), &light, t0())
        .await
        .expect("claim")
        .expect("task");
    store.cancel_job(job, t0()).await.expect("cancel");
    let report = store
        .reap(t0() + LEASE + Duration::from_secs(1))
        .await
        .expect("reap");
    assert_eq!(report.cancelled, 1);
    assert_eq!(leased_count(&pool, job).await, 0);
    assert_counters(&pool, job).await;
}

#[tokio::test]
async fn release_requeues_without_counting_an_attempt() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let first = store
        .claim(&worker("w"), &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    store
        .release(first.id, first.lease, t0())
        .await
        .expect("release");
    let again = store
        .claim(&worker("w"), &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    assert_eq!(again.id, first.id);
    assert_eq!(again.attempts, 1);
    assert_counters(&pool, id).await;
}

#[tokio::test]
async fn an_empty_plan_skips_straight_to_assemble() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = job_with_extracts(&store, &[], "extract.light").await;
    assert_eq!(phase_count(&pool, job, "extract").await, 0);
    assert_eq!(phase_count(&pool, job, "assemble").await, 1);
    assert_counters(&pool, job).await;
}

#[tokio::test]
async fn an_erase_job_runs_plan_erase_verify_section_verify_finalize_to_success() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = job_with_tasks(&store, JobKind::Erase, 3, &[1, 1], "erase").await;
    let eraser = profile(&["erase"], 100);
    for _ in 0..2 {
        let task = store
            .claim(&worker("e"), &eraser, t0())
            .await
            .expect("claim")
            .expect("erase");
        assert_eq!(task.phase, TaskPhase::Erase);
        store
            .complete(task.id, task.lease, Completion::default(), t0())
            .await
            .expect("complete");
    }
    let verify = store
        .claim(&worker("c"), &control(), t0())
        .await
        .expect("claim")
        .expect("verify");
    assert_eq!(verify.phase, TaskPhase::Verify);
    let mut checks = fan_out(TaskPhase::SectionVerify, &[1], "erase");
    checks[0].partition = None;
    store
        .complete(
            verify.id,
            verify.lease,
            Completion {
                next: checks,
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("complete");
    let check = store
        .claim(&worker("e"), &eraser, t0())
        .await
        .expect("claim")
        .expect("section verify");
    assert_eq!(check.phase, TaskPhase::SectionVerify);
    assert_eq!(check.section.as_deref(), Some("orders"));
    store
        .complete(check.id, check.lease, Completion::default(), t0())
        .await
        .expect("complete");
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(
        record.status,
        JobStatus::Running,
        "verify is not the last phase"
    );
    let finalize = store
        .claim(&worker("c"), &control(), t0())
        .await
        .expect("claim")
        .expect("finalize");
    assert_eq!(finalize.phase, TaskPhase::Finalize);
    let mut tx = store.begin().await.expect("begin");
    let settled = store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, t0())
        .await
        .expect("finalize");
    assert_eq!(settled, Settle::Applied);
    store.commit(tx).await.expect("commit");
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Succeeded);
    assert_counters(&pool, job).await;
}

fn leveled(levels: &[u32]) -> Vec<NewTask> {
    levels
        .iter()
        .enumerate()
        .map(|(i, level)| NewTask {
            id: TaskId::new(),
            phase: TaskPhase::Erase,
            class: class("erase"),
            section: Some(format!("s{i}")),
            partition: Some(Partition {
                bounds: serde_json::json!({}),
                cost: 1,
            }),
            seq: 0,
            level: *level,
        })
        .collect()
}

async fn erase_job_with_levels(store: &PgJobStore, levels: &[u32]) -> JobId {
    let job = new_job(JobKind::Erase, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let plan = claim_plan(store, id).await;
    let next = leveled(levels);
    store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next,
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("complete plan");
    id
}

/// Claims every erase task that is available now, by section.
async fn claim_all_erases(store: &PgJobStore) -> Vec<ClaimedTask> {
    let eraser = profile(&["erase"], 100);
    let mut claimed = Vec::new();
    while let Some(task) = store
        .claim(&worker("e"), &eraser, t0())
        .await
        .expect("claim")
    {
        claimed.push(task);
    }
    claimed.sort_by(|a, b| a.section.cmp(&b.section));
    claimed
}

/// Pins the erase order: a section must not be erased while a section it is ordered after still
/// has work, and a level with no tasks must not stall the ones above it.
#[tokio::test]
async fn erase_levels_are_released_one_at_a_time_in_order() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    // s0, s1 at level 0; s2 at level 1; s3 at level 3 (level 2 is empty).
    let job = erase_job_with_levels(&store, &[0, 0, 1, 3]).await;
    let sections = |tasks: &[ClaimedTask]| -> Vec<String> {
        tasks.iter().filter_map(|t| t.section.clone()).collect()
    };

    let first = claim_all_erases(&store).await;
    assert_eq!(sections(&first), ["s0", "s1"]);
    store
        .complete(first[0].id, first[0].lease, Completion::default(), t0())
        .await
        .expect("complete");
    assert!(
        claim_all_erases(&store).await.is_empty(),
        "level 1 started while level 0 still had a task"
    );
    store
        .complete(first[1].id, first[1].lease, Completion::default(), t0())
        .await
        .expect("complete");

    let second = claim_all_erases(&store).await;
    assert_eq!(sections(&second), ["s2"]);
    store
        .complete(second[0].id, second[0].lease, Completion::default(), t0())
        .await
        .expect("complete");

    let third = claim_all_erases(&store).await;
    assert_eq!(sections(&third), ["s3"]);
    assert_eq!(phase_count(&pool, job, "verify").await, 0);
    store
        .complete(third[0].id, third[0].lease, Completion::default(), t0())
        .await
        .expect("complete");
    assert_eq!(phase_count(&pool, job, "verify").await, 1);
    assert_counters(&pool, job).await;
}

/// A plan whose lowest level is above 0 must still release it, or the job waits forever.
#[tokio::test]
async fn a_plan_without_level_zero_releases_its_lowest_level() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    erase_job_with_levels(&store, &[2, 5]).await;
    let first = claim_all_erases(&store).await;
    assert_eq!(first.len(), 1);
    assert_eq!(first[0].section.as_deref(), Some("s0"));
}

/// Pins the cancel after a freeze: an erasure is created in the transaction that freezes its
/// subject, so a cancel would leave the account frozen and nothing left to finish it.
#[tokio::test]
async fn an_erasure_cannot_be_cancelled() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = erase_job_with_levels(&store, &[0]).await;
    let refused = store.cancel_job(job, t0()).await;
    assert_eq!(refused, Err(StoreError::NotCancellable(job)));
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Running);
    assert_eq!(
        claim_all_erases(&store).await.len(),
        1,
        "its tasks still run"
    );
}

async fn subject_refs(pool: &PgPool) -> Vec<Option<String>> {
    sqlx::query_scalar!("SELECT subject_ref FROM tabula.jobs ORDER BY created_at, id")
        .fetch_all(pool)
        .await
        .expect("read")
}

async fn subject_identifiers(pool: &PgPool) -> Vec<serde_json::Value> {
    sqlx::query_scalar!("SELECT subject_identifiers FROM tabula.jobs ORDER BY created_at, id")
        .fetch_all(pool)
        .await
        .expect("read")
}

fn email(address: &str) -> SubjectIdentifiers {
    SubjectIdentifiers::new()
        .with(Namespace::new("email").expect("namespace"), address)
        .expect("identifiers")
}

/// A job's identifiers reach every claim of its tasks unchanged.
#[tokio::test]
async fn a_claim_carries_the_jobs_identifiers() {
    let pool = support::fresh_pool().await;
    let store = store(pool, 4);
    let mut job = new_job(JobKind::Export, 3);
    job.identifiers = email("subject-1@example.org");
    let id = job.id;
    store.create_job(job, t0()).await.expect("create");
    let plan = claim_plan(&store, id).await;
    assert_eq!(plan.identifiers, email("subject-1@example.org"));
}

/// The finalize transaction is all or nothing: without the task's completion it does not
/// commit, and dropped it leaves every job of the subject as it was.
#[tokio::test]
async fn a_finalize_transaction_commits_only_with_its_task_completed() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = erase_job_with_levels(&store, &[]).await;
    let mut export = new_job(JobKind::Export, 3);
    export.identifiers = email("subject-1@example.org");
    store
        .create_job(export, t0() + Duration::from_secs(1))
        .await
        .expect("export");
    let mut other = new_job(JobKind::Export, 3);
    other.subject = Some(SubjectRef::new("subject-2").expect("valid subject"));
    other.identifiers = email("subject-2@example.org");
    store
        .create_job(other, t0() + Duration::from_secs(2))
        .await
        .expect("other export");
    let subject = SubjectRef::new("subject-1").expect("valid subject");

    let mut tx = store.begin().await.expect("begin");
    assert_eq!(
        store
            .forget_subject(tx.as_mut(), &subject)
            .await
            .expect("forget"),
        2
    );
    assert!(
        store.commit(tx).await.is_err(),
        "committed with no finalize"
    );
    assert_eq!(
        subject_refs(&pool).await,
        [
            Some("subject-1".to_owned()),
            Some("subject-1".to_owned()),
            Some("subject-2".to_owned())
        ],
        "a refused commit kept its writes"
    );

    let verify = store
        .claim(&worker("c"), &control(), t0())
        .await
        .expect("claim")
        .expect("verify");
    store
        .complete(verify.id, verify.lease, Completion::default(), t0())
        .await
        .expect("complete");
    let finalize = store
        .claim(&worker("c"), &control(), t0())
        .await
        .expect("claim")
        .expect("finalize");
    let mut tx = store.begin().await.expect("begin");
    store
        .forget_subject(tx.as_mut(), &subject)
        .await
        .expect("forget");
    store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, t0())
        .await
        .expect("finalize");
    drop(tx);
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(
        record.status,
        JobStatus::Running,
        "a dropped transaction applied"
    );

    let mut tx = store.begin().await.expect("begin");
    store
        .forget_subject(tx.as_mut(), &subject)
        .await
        .expect("forget");
    store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, t0())
        .await
        .expect("finalize");
    store.commit(tx).await.expect("commit");
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Succeeded);
    assert_eq!(
        subject_refs(&pool).await,
        [None, None, Some("subject-2".to_owned())],
        "only the erased subject is forgotten"
    );
    assert_eq!(
        subject_identifiers(&pool).await,
        [
            serde_json::json!({}),
            serde_json::json!({}),
            serde_json::json!({"email": "subject-2@example.org"})
        ],
        "the erased subject's identifiers go with it"
    );
    assert_counters(&pool, job).await;
}

/// A failed erasure stays failed until an operator retries it; the retry runs its failed work
/// again with fresh attempts.
#[tokio::test]
async fn a_failed_job_runs_again_when_retried() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = erase_job_with_levels(&store, &[0, 1]).await;
    assert!(
        !store.retry_job(job, t0()).await.expect("retry"),
        "retried a running job"
    );
    let task = claim_all_erases(&store).await.remove(0);
    store
        .fail(
            task.id,
            task.lease,
            FailureKind::Permanent,
            "boom",
            None,
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(
        store.job(job).await.expect("read").expect("job").status,
        JobStatus::Failed
    );

    assert!(store.retry_job(job, t0()).await.expect("retry"));
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Queued);
    assert_eq!(record.error, None);
    let again = claim_all_erases(&store).await;
    assert_eq!(again.len(), 1, "only the lowest level runs first");
    assert_eq!(again[0].section.as_deref(), Some("s0"));
    assert_eq!(again[0].attempts, 1);
    let progress = store.task_progress(job).await.expect("progress");
    assert!(
        progress
            .iter()
            .any(|t| t.section.as_deref() == Some("s1") && t.held)
    );
}

/// Erasure ends the subject's exports first, and reports each so their blobs can be deleted.
#[tokio::test]
async fn ending_a_subjects_exports_cancels_the_running_ones() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let running = new_job(JobKind::Export, 3);
    let running_id = running.id;
    store.create_job(running, t0()).await.expect("create");
    let mut other = new_job(JobKind::Export, 3);
    other.subject = Some(SubjectRef::new("subject-2").expect("valid subject"));
    let other_id = other.id;
    store.create_job(other, t0()).await.expect("create");

    let subject = SubjectRef::new("subject-1").expect("valid subject");
    let ended = store
        .end_subject_exports(&subject, t0())
        .await
        .expect("end");
    assert_eq!(ended, vec![running_id]);
    let status = |id| store.job(id);
    assert_eq!(
        status(running_id).await.expect("read").expect("job").status,
        JobStatus::Cancelled
    );
    assert_eq!(
        status(other_id).await.expect("read").expect("job").status,
        JobStatus::Queued
    );
}

/// An export's plan fans out one section plan per section; a section enqueued twice, as a
/// retried plan does, stays one task, and the section plan carries the section's class.
#[tokio::test]
async fn a_section_plan_is_enqueued_once_per_section() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let plan = claim_plan(&store, id).await;
    let mut next = fan_out(TaskPhase::SectionPlan, &[1, 1], "extract.api");
    next[1].seq = 0;
    store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next,
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("complete plan");
    assert_eq!(phase_count(&pool, id, "section_plan").await, 1);
    assert_counters(&pool, id).await;
    assert!(
        store
            .claim(&worker("w"), &control(), t0())
            .await
            .expect("claim")
            .is_none(),
        "the section plan is in the section's class, not the control class"
    );
    let section = store
        .claim(&worker("w"), &profile(&["extract.api"], 10), t0())
        .await
        .expect("claim")
        .expect("section plan");
    assert_eq!(section.phase, TaskPhase::SectionPlan);
}

/// Pins plan idempotency: task ids are fresh on every plan run, so only the `(section, seq)`
/// slot identifies a partition. The same slot enqueued twice must become one task.
#[tokio::test]
async fn a_fan_out_slot_is_enqueued_once() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let plan = claim_section_plan(&store, id).await;
    let mut next = fan_out(TaskPhase::Extract, &[1, 1], "extract.light");
    next.extend(fan_out(TaskPhase::Extract, &[1, 1], "extract.light"));
    store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next,
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("complete plan");
    assert_eq!(phase_count(&pool, id, "extract").await, 2);
    assert_counters(&pool, id).await;
}

#[tokio::test]
async fn an_extract_cannot_enqueue_more_extracts() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = job_with_extracts(&store, &[1, 1], "extract.light").await;
    let light = profile(&["extract.light"], 100);
    let task = store
        .claim(&worker("w"), &light, t0())
        .await
        .expect("claim")
        .expect("task");
    let err = store
        .complete(
            task.id,
            task.lease,
            Completion {
                next: fan_out(TaskPhase::Extract, &[1], "extract.light"),
                ..Completion::default()
            },
            t0(),
        )
        .await;
    assert!(matches!(err, Err(StoreError::Corrupt(_))));
    assert_eq!(phase_count(&pool, job, "extract").await, 2);
    assert_counters(&pool, job).await;
}

#[tokio::test]
async fn complete_rejects_tasks_for_the_wrong_phase() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let plan = claim_plan(&store, id).await;
    let result = store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next: fan_out(TaskPhase::Erase, &[1], "erase"),
                ..Completion::default()
            },
            t0(),
        )
        .await;
    assert!(matches!(result, Err(StoreError::Corrupt(_))));
    assert_eq!(
        task_status(&pool, plan.id).await,
        "leased",
        "nothing was written"
    );
}

#[tokio::test]
async fn creating_a_job_wakes_a_waiting_worker() {
    let pool = support::fresh_pool().await;
    let store = Arc::new(store(pool.clone(), 8));
    let sleeper = {
        let store = Arc::clone(&store);
        tokio::spawn(async move {
            store.wait_for_work(Duration::from_secs(20)).await;
            std::time::Instant::now()
        })
    };
    // The job must commit after the waiter subscribed, or its notification goes to no one.
    // Bounded on its own, so a slow subscription cannot eat the waiter's timeout.
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let listening: i64 = sqlx::query_scalar(
                // `idle`: the LISTEN has finished, and in autocommit it is committed, which is
                // when it takes effect. While it runs it shows as `active`.
                "SELECT count(*) FROM pg_stat_activity
                 WHERE datname = current_database() AND query ILIKE 'LISTEN%'
                   AND state = 'idle'",
            )
            .fetch_one(&pool)
            .await
            .expect("activity");
            if listening > 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the waiter subscribes");
    let before = std::time::Instant::now();
    store
        .create_job(new_job(JobKind::Export, 3), t0())
        .await
        .expect("create job");
    // Measured from the commit, so a slow setup cannot fail the test.
    let created = std::time::Instant::now();
    let woke = sleeper.await.expect("waiter");
    assert!(
        woke > before,
        "the waiter returned before the job was created"
    );
    let waited = woke.saturating_duration_since(created);
    assert!(
        waited < Duration::from_secs(10),
        "woke {waited:?} after the commit"
    );
}

#[tokio::test]
async fn migrations_keep_their_history_out_of_the_host_table() {
    let pool = support::fresh_pool().await;
    let tabula = sqlx::query_scalar!(r#"SELECT count(*) AS "n!" FROM tabula._sqlx_migrations"#)
        .fetch_one(&pool)
        .await
        .expect("tabula history exists");
    assert!(tabula >= 1);
    let public = sqlx::query_scalar!("SELECT to_regclass('public._sqlx_migrations')::text")
        .fetch_one(&pool)
        .await
        .expect("lookup");
    assert_eq!(public, None);
    // Running again is a no-op.
    tabula_store_pg::migrate(&pool)
        .await
        .expect("re-run migrations");
}

async fn lease_state(pool: &PgPool, job: JobId) -> (String, i32, Option<OffsetDateTime>) {
    let row = sqlx::query!(
        "SELECT status, attempts, lease_expires_at FROM tabula.tasks WHERE job_id = $1",
        job.as_uuid(),
    )
    .fetch_one(pool)
    .await
    .expect("the job's only task");
    (row.status, row.attempts, row.lease_expires_at)
}

/// Pins the overflow: an oversized lease or retry backoff overflowed the date arithmetic and
/// panicked the store; it must be rejected as `Corrupt`, with the lease and task left unchanged.
#[tokio::test]
async fn an_unrepresentable_lease_or_backoff_is_rejected_without_a_write() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");

    let huge = {
        let mut v = control();
        v.lease = Duration::MAX;
        v
    };
    let claimed = store.claim(&worker("w"), &huge, t0()).await;
    assert!(
        matches!(claimed, Err(StoreError::Corrupt(_))),
        "{claimed:?}"
    );
    assert_eq!(lease_state(&pool, id).await, ("queued".to_owned(), 0, None));

    // Control: a representable lease expires exactly one lease after `now`.
    let task = store
        .claim(&worker("w"), &control(), t0())
        .await
        .expect("claim")
        .expect("task");
    let leased = ("leased".to_owned(), 1, Some(t0() + LEASE));
    assert_eq!(lease_state(&pool, id).await, leased);

    let beat = store
        .heartbeat(task.id, task.lease, Duration::MAX, t0())
        .await;
    assert!(matches!(beat, Err(StoreError::Corrupt(_))), "{beat:?}");
    assert_eq!(lease_state(&pool, id).await, leased);

    let slow_retries = PgJobStore::new(pool.clone(), {
        let mut v = PgStoreConfig::default();
        v.retry_base = Duration::MAX;
        v.retry_max = Duration::MAX;
        v
    });
    let failed = slow_retries
        .fail(
            task.id,
            task.lease,
            FailureKind::Transient,
            "boom",
            None,
            t0(),
        )
        .await;
    assert!(matches!(failed, Err(StoreError::Corrupt(_))), "{failed:?}");
    assert_eq!(lease_state(&pool, id).await, leased);
    assert_counters(&pool, id).await;
}

/// Pins the leaked working files: an ended job is listed for two blob sweeps, one `delay` apart,
/// so a part a late writer created after the first sweep is still removed by the second.
#[tokio::test]
async fn an_ended_job_is_due_for_two_blob_sweeps() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let running = new_job(JobKind::Export, 3);
    store.create_job(running, t0()).await.expect("create job");
    let ended = new_job(JobKind::Export, 3);
    let id = ended.id;
    store.create_job(ended, t0()).await.expect("create job");
    store.cancel_job(id, t0()).await.expect("cancel");

    let delay = Duration::from_secs(60);
    let due = |at: Duration| store.blob_sweeps_due(delay, t0() + at, 10);
    assert_eq!(due(Duration::from_secs(59)).await.expect("due"), vec![]);
    let first = BlobSweep { job: id, done: 0 };
    assert_eq!(due(delay).await.expect("due"), vec![first]);

    store
        .record_blob_sweep(first, t0() + delay)
        .await
        .expect("record");
    // A second worker that ran the same sweep records nothing more.
    store
        .record_blob_sweep(first, t0() + delay)
        .await
        .expect("record again");
    assert_eq!(due(delay).await.expect("due"), vec![]);
    let second = BlobSweep { job: id, done: 1 };
    assert_eq!(due(delay * 2).await.expect("due"), vec![second]);

    store
        .record_blob_sweep(second, t0() + delay * 2)
        .await
        .expect("record");
    assert_eq!(
        due(Duration::from_hours(24)).await.expect("due"),
        vec![],
        "a job is swept {BLOB_SWEEPS} times, then never listed again"
    );
}

/// Pins the starved sweep: the oldest due jobs were listed first on every pass, so jobs whose
/// delete kept failing filled each batch and later jobs were never swept.
#[tokio::test]
async fn a_deferred_blob_sweep_lets_later_jobs_through() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let stuck = new_job(JobKind::Export, 3);
    let stuck_id = stuck.id;
    store.create_job(stuck, t0()).await.expect("create job");
    store.cancel_job(stuck_id, t0()).await.expect("cancel");
    let later = new_job(JobKind::Export, 3);
    let later_id = later.id;
    store.create_job(later, t0()).await.expect("create job");
    store
        .cancel_job(later_id, t0() + Duration::from_secs(1))
        .await
        .expect("cancel");

    let delay = Duration::from_secs(60);
    let at = t0() + Duration::from_secs(120);
    let due = |now| store.blob_sweeps_due(delay, now, 1);
    let first = BlobSweep {
        job: stuck_id,
        done: 0,
    };
    assert_eq!(due(at).await.expect("due"), vec![first]);

    store
        .defer_blob_sweep(first, delay, at)
        .await
        .expect("defer");
    assert_eq!(
        due(at).await.expect("due"),
        vec![BlobSweep {
            job: later_id,
            done: 0
        }],
        "the deferred job must not hold the batch"
    );
    // Still retryable once its retry time has come.
    let retry = at + delay;
    store
        .record_blob_sweep(
            BlobSweep {
                job: later_id,
                done: 0,
            },
            at,
        )
        .await
        .expect("record");
    assert_eq!(due(retry).await.expect("due"), vec![first]);
}

/// Concurrent creators for one subject must not both pass the active-job check: without the
/// advisory lock two requests in flight each saw no active job and both inserted one.
#[tokio::test]
async fn only_one_active_job_per_subject_and_kind_is_created() {
    let pool = support::fresh_pool().await;
    let store = Arc::new(store(pool.clone(), 8));
    let creators: Vec<_> = (0..8)
        .map(|_| {
            let store = Arc::clone(&store);
            tokio::spawn(async move {
                store
                    .create_job_unless_active(new_job(JobKind::Export, 3), t0())
                    .await
                    .expect("create")
            })
        })
        .collect();
    let mut created = 0;
    for creator in creators {
        if creator.await.expect("join") == CreateOutcome::Created {
            created += 1;
        }
    }
    assert_eq!(created, 1);
    let first = SubjectRef::new("subject-1").expect("valid subject");
    let active = store
        .active_job(JobKind::Export, &first)
        .await
        .expect("active");
    assert!(active.is_some());
    assert_eq!(
        store.active_job(JobKind::Erase, &first).await,
        Ok(None),
        "another kind has no active job yet"
    );

    // Another kind, or another subject, is not blocked.
    let erase = new_job(JobKind::Erase, 3);
    assert_eq!(
        store
            .create_job_unless_active(erase, t0())
            .await
            .expect("create"),
        CreateOutcome::Created
    );
    let mut other = new_job(JobKind::Export, 3);
    other.subject = Some(SubjectRef::new("subject-2").expect("valid subject"));
    assert_eq!(
        store
            .create_job_unless_active(other, t0())
            .await
            .expect("create"),
        CreateOutcome::Created
    );

    // Once the active job ends, a new one may start.
    let subject = SubjectRef::new("subject-1").expect("valid subject");
    let jobs = store
        .jobs_for_subject(JobKind::Export, &subject, 10)
        .await
        .expect("list");
    assert_eq!(jobs.len(), 1);
    store
        .cancel_job(jobs[0].record.id, t0())
        .await
        .expect("cancel");
    let next = new_job(JobKind::Export, 3);
    let next_id = next.id;
    assert_eq!(
        store
            .create_job_unless_active(next, t0() + Duration::from_secs(1))
            .await
            .expect("create"),
        CreateOutcome::Created
    );
    let jobs = store
        .jobs_for_subject(JobKind::Export, &subject, 10)
        .await
        .expect("list");
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0].record.id, next_id, "newest first");
    assert_eq!(
        store.active_job(JobKind::Export, &subject).await,
        Ok(Some(next_id))
    );
    assert_eq!(jobs[1].record.status, JobStatus::Cancelled);

    let summary = store
        .job_summary(next_id)
        .await
        .expect("summary")
        .expect("exists");
    assert_eq!(summary.subject, Some(subject));
    assert_eq!(summary.external_ref, "request-1");
    assert_eq!(summary.as_of, t0());
    assert!(summary.finished_at.is_none());
    assert!(
        store
            .job_summary(JobId::new())
            .await
            .expect("summary")
            .is_none()
    );
}

/// Pins the misuse guards on `complete`: a finalize settles only through `complete_finalize`,
/// and a fan-out task must name its section.
#[tokio::test]
async fn complete_refuses_a_finalize_and_a_task_without_a_section() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let plan = claim_plan(&store, id).await;
    let mut next = fan_out(TaskPhase::SectionPlan, &[1], "control");
    next[0].section = None;
    let result = store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next,
                ..Completion::default()
            },
            t0(),
        )
        .await;
    assert!(matches!(result, Err(StoreError::Corrupt(_))));
    assert_eq!(task_status(&pool, plan.id).await, "leased");

    let erase = erase_job_with_levels(&store, &[]).await;
    let verify = store
        .claim(&worker("c"), &control(), t0())
        .await
        .expect("claim")
        .expect("verify");
    store
        .complete(verify.id, verify.lease, Completion::default(), t0())
        .await
        .expect("complete");
    let finalize = store
        .claim(&worker("c"), &control(), t0())
        .await
        .expect("claim")
        .expect("finalize");
    assert_eq!(finalize.phase, TaskPhase::Finalize);
    let result = store
        .complete(finalize.id, finalize.lease, Completion::default(), t0())
        .await;
    assert!(matches!(result, Err(StoreError::Corrupt(_))));
    assert_eq!(task_status(&pool, finalize.id).await, "leased");
    assert_eq!(
        store.job(erase).await.expect("read").expect("job").status,
        JobStatus::Running
    );
}

/// Pins the transaction roles and owners: a finalize transaction does not commit through the
/// restriction store, and no transaction commits through a store on another database.
#[tokio::test]
async fn a_transaction_commits_only_through_its_own_store_and_role() {
    let store = store(support::fresh_pool().await, 8);
    let other = PgJobStore::new(support::fresh_pool().await, PgStoreConfig::default());
    let tx = JobStore::begin(&store).await.expect("begin");
    assert!(matches!(
        tabula_core::RestrictionStore::commit(&store, tx).await,
        Err(StoreError::Corrupt(_))
    ));
    let tx = tabula_core::RestrictionStore::begin(&store)
        .await
        .expect("begin");
    assert!(matches!(
        JobStore::commit(&store, tx).await,
        Err(StoreError::Corrupt(_))
    ));
    let tx = tabula_core::RestrictionStore::begin(&store)
        .await
        .expect("begin");
    assert!(matches!(
        tabula_core::RestrictionStore::commit(&other, tx).await,
        Err(StoreError::Corrupt(_))
    ));
    let tx = tabula_core::RestrictionStore::begin(&store)
        .await
        .expect("begin");
    tabula_core::RestrictionStore::commit(&store, tx)
        .await
        .expect("own commit");
}

/// Exports `subject-1` to its assemble task and fails that with `error`, as a resumable
/// assembly failure does.
async fn failed_at_assembly(store: &PgJobStore, error: &str) -> JobId {
    let job = job_with_extracts(store, &[1], "extract.light").await;
    let light = profile(&["extract.light"], 100);
    let extract = store
        .claim(&worker("w"), &light, t0())
        .await
        .expect("claim")
        .expect("extract");
    store
        .complete(extract.id, extract.lease, Completion::default(), t0())
        .await
        .expect("complete");
    let assemble = store
        .claim(&worker("c"), &control(), t0())
        .await
        .expect("claim")
        .expect("assemble");
    assert_eq!(assemble.phase, TaskPhase::Assemble);
    store
        .fail(
            assemble.id,
            assemble.lease,
            FailureKind::Permanent,
            error,
            None,
            t0(),
        )
        .await
        .expect("fail");
    job
}

/// Pins the purge on a failed export: it once withdrew the delivery of a job with no volumes,
/// which `retry_job` does not undo, so a retried export that succeeded was never delivered.
#[tokio::test]
async fn purging_a_failed_export_leaves_its_retry_deliverable() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = failed_at_assembly(&store, "boom").await;
    assert_eq!(
        TicketStore::purge_volumes(&store, job, t0())
            .await
            .expect("purge"),
        0
    );
    let withdrawn: bool =
        sqlx::query_scalar("SELECT delivery_withdrawn FROM tabula.jobs WHERE id = $1")
            .bind(job.as_uuid())
            .fetch_one(&pool)
            .await
            .expect("read");
    assert!(!withdrawn, "a failed export's delivery was withdrawn");
    assert!(store.retry_job(job, t0()).await.expect("retry"));
}

/// Pins the retry after the blob sweep began: the parts may be gone, so the export starts
/// over from planning instead of assembling parts that no longer exist.
#[tokio::test]
async fn a_retry_after_the_blob_sweep_plans_the_export_again() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = failed_at_assembly(&store, "boom").await;
    let delay = Duration::from_secs(60);
    let sweep = BlobSweep { job, done: 0 };
    assert_eq!(
        store
            .blob_sweeps_due(delay, t0() + delay, 10)
            .await
            .expect("due"),
        vec![sweep]
    );
    assert!(
        store
            .begin_blob_sweep(sweep, Duration::from_secs(600), t0() + delay)
            .await
            .expect("begin")
    );
    store
        .record_blob_sweep(sweep, t0() + delay)
        .await
        .expect("record");

    assert!(store.retry_job(job, t0() + delay).await.expect("retry"));
    assert_eq!(phase_count(&pool, job, "extract").await, 0);
    assert_eq!(phase_count(&pool, job, "assemble").await, 0);
    let parts: i64 = sqlx::query_scalar("SELECT count(*) FROM tabula.parts WHERE job_id = $1")
        .bind(job.as_uuid())
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(parts, 0);
    let plan = store
        .claim(&worker("planner"), &control(), t0() + delay)
        .await
        .expect("claim")
        .expect("plan task is queued");
    assert_eq!((plan.job_id, plan.phase), (job, TaskPhase::Plan));
    assert_eq!(plan.attempts, 1);
    assert_counters(&pool, job).await;
    // A sweep listed before the retry no longer applies.
    assert!(
        !store
            .begin_blob_sweep(sweep, Duration::from_secs(600), t0() + delay)
            .await
            .expect("begin")
    );
}

/// Pins a retry during a sweep's delete: the re-planned export writes its parts under the
/// prefix being deleted, so the retry waits until the sweep is recorded or its hold runs out,
/// and no second worker reserves the same sweep meanwhile.
#[tokio::test]
async fn a_retry_waits_for_a_sweep_still_deleting() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = failed_at_assembly(&store, "boom").await;
    let delay = Duration::from_secs(60);
    let hold = Duration::from_secs(600);
    let sweep = BlobSweep { job, done: 0 };
    let begun = t0() + delay;
    assert!(
        store
            .begin_blob_sweep(sweep, hold, begun)
            .await
            .expect("begin")
    );

    let during = begun + Duration::from_secs(1);
    assert_eq!(
        store.retry_job(job, during).await,
        Err(StoreError::Busy(job))
    );
    assert!(
        !store
            .begin_blob_sweep(sweep, hold, during)
            .await
            .expect("begin"),
        "a held sweep was reserved twice"
    );
    assert_eq!(phase_count(&pool, job, "assemble").await, 1);

    // A sweeper that died leaves the hold to run out.
    let after = begun + hold + Duration::from_secs(1);
    assert!(store.retry_job(job, after).await.expect("retry"));
    assert_eq!(phase_count(&pool, job, "assemble").await, 0);
}

/// Pins the sweep listed before a retry: once the retry clears the job's end, the sweep is
/// refused and the parts are kept.
#[tokio::test]
async fn a_sweep_listed_before_a_retry_deletes_nothing() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let job = failed_at_assembly(&store, "boom").await;
    let delay = Duration::from_secs(60);
    let sweep = BlobSweep { job, done: 0 };
    assert_eq!(
        store
            .blob_sweeps_due(delay, t0() + delay, 10)
            .await
            .expect("due"),
        vec![sweep]
    );
    assert!(store.retry_job(job, t0() + delay).await.expect("retry"));
    assert!(
        !store
            .begin_blob_sweep(sweep, Duration::from_secs(600), t0() + delay)
            .await
            .expect("begin"),
        "a retried job was reserved for deletion"
    );
    assert_eq!(phase_count(&pool, job, "assemble").await, 1);
}

/// Pins erasure over a failed export: it is cancelled, so it cannot be retried over the
/// erased subject's parts.
#[tokio::test]
async fn ending_a_subjects_exports_withdraws_the_failed_ones() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 8);
    let failed = failed_at_assembly(&store, "boom").await;
    let subject = SubjectRef::new("subject-1").expect("valid subject");
    let ended = store
        .end_subject_exports(&subject, t0())
        .await
        .expect("end");
    assert_eq!(ended, vec![failed]);
    assert_eq!(
        store.job(failed).await.expect("read").expect("job").status,
        JobStatus::Cancelled
    );
    assert!(!store.retry_job(failed, t0()).await.expect("retry"));
}

#[tokio::test]
async fn the_plans_part_key_reaches_every_later_task() {
    let store = store(support::fresh_pool().await, 4);
    let job = new_job(JobKind::Export, 3);
    let id = job.id;
    store.create_job(job, t0()).await.expect("create job");
    let plan = claim_plan(&store, id).await;
    assert_eq!(plan.part_key, None, "a new job has no part key yet");

    let key = WrappedKey {
        key_id: "kek-1".to_owned(),
        bytes: vec![7; 60],
    };
    let section = plan_sections(&store, &plan, Some(key.clone())).await;
    assert_eq!(section.part_key, Some(key.clone()));
    let settled = store
        .complete(
            section.id,
            section.lease,
            Completion {
                next: fan_out(TaskPhase::Extract, &[1], "extract.light"),
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("complete section plan");
    assert_eq!(settled, Settle::Applied);

    let extract = store
        .claim(&worker("w"), &profile(&["extract.light"], 10), t0())
        .await
        .expect("claim")
        .expect("extract is queued");
    assert_eq!(extract.part_key, Some(key));

    let refused = store
        .complete(
            extract.id,
            extract.lease,
            Completion {
                part_key: Some(WrappedKey {
                    key_id: "kek-1".to_owned(),
                    bytes: vec![8; 60],
                }),
                ..Completion::default()
            },
            t0(),
        )
        .await;
    assert!(
        matches!(refused, Err(StoreError::Corrupt(_))),
        "only the plan records a part key: {refused:?}"
    );
}

#[tokio::test]
async fn the_same_subject_id_in_two_tenants_is_two_subjects() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 4);
    let acme = TenantId::new("acme").expect("tenant");
    let in_acme = SubjectRef::in_tenant(acme, "subject-1").expect("subject");
    let mut acme_job = new_job(JobKind::Export, 3);
    acme_job.subject = Some(in_acme.clone());
    let acme_id = acme_job.id;
    let default_job = new_job(JobKind::Export, 3);
    let default_id = default_job.id;
    for job in [acme_job, default_job] {
        assert_eq!(
            store.create_job_unless_active(job, t0()).await,
            Ok(CreateOutcome::Created),
            "an active job in another tenant does not block"
        );
    }
    assert_eq!(
        store.active_job(JobKind::Export, &in_acme).await,
        Ok(Some(acme_id))
    );
    let default_subject = SubjectRef::new("subject-1").expect("subject");
    assert_eq!(
        store.active_job(JobKind::Export, &default_subject).await,
        Ok(Some(default_id))
    );

    // Every child row carries its job's tenant, and cannot carry another.
    let tenants: Vec<String> = sqlx::query_scalar!(
        "SELECT tenant_id FROM tabula.tasks WHERE job_id = $1",
        acme_id.as_uuid()
    )
    .fetch_all(&pool)
    .await
    .expect("read");
    assert_eq!(tenants, vec!["acme".to_owned()]);
    let moved = sqlx::query!(
        "UPDATE tabula.tasks SET tenant_id = 'default' WHERE job_id = $1",
        acme_id.as_uuid()
    )
    .execute(&pool)
    .await;
    assert!(moved.is_err(), "a task cannot leave its job's tenant");

    // A claim reports the subject with its tenant.
    let mut subjects = Vec::new();
    for _ in 0..2 {
        let plan = store
            .claim(&worker("planner"), &control(), t0())
            .await
            .expect("claim")
            .expect("plan");
        subjects.push(plan.subject.expect("subject"));
    }
    assert!(subjects.contains(&in_acme) && subjects.contains(&default_subject));
}

async fn retry_state(pool: &PgPool, task: TaskId) -> (String, i32, i32, OffsetDateTime) {
    let row = sqlx::query!(
        "SELECT status, attempts, deferrals, available_at FROM tabula.tasks WHERE id = $1",
        task.as_uuid()
    )
    .fetch_one(pool)
    .await
    .expect("task");
    (row.status, row.attempts, row.deferrals, row.available_at)
}

async fn claim_extract(store: &PgJobStore, at: OffsetDateTime) -> ClaimedTask {
    store
        .claim(&worker("w"), &profile(&["extract.light"], 10), at)
        .await
        .expect("claim")
        .expect("extract is queued")
}

#[tokio::test]
async fn a_task_whose_source_is_not_ready_waits_without_spending_an_attempt() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 4);
    let job = job_with_extracts(&store, &[1], "extract.light").await;
    let task = claim_extract(&store, t0()).await;
    let hint = t0() + Duration::from_secs(120);
    let settled = store
        .fail(
            task.id,
            task.lease,
            FailureKind::NotReady,
            "export pending",
            Some(hint),
            t0(),
        )
        .await;
    assert_eq!(settled, Ok(Settle::Applied));
    assert_eq!(
        retry_state(&pool, task.id).await,
        ("queued".to_owned(), 0, 1, hint),
        "requeued at the hint, attempt given back, deferral counted"
    );
    assert_eq!(status(&store, job).await, JobStatus::Running);

    // A hint past the cap waits only as long as the cap.
    let again = claim_extract(&store, hint).await;
    let far = hint + Duration::from_hours(365 * 24);
    store
        .fail(
            again.id,
            again.lease,
            FailureKind::NotReady,
            "export pending",
            Some(far),
            hint,
        )
        .await
        .expect("defer");
    let (_, attempts, deferrals, available_at) = retry_state(&pool, task.id).await;
    assert_eq!((attempts, deferrals), (0, 2));
    assert_eq!(
        available_at,
        hint + PgStoreConfig::default().retry_after_max
    );
}

#[tokio::test]
async fn a_source_still_not_ready_at_the_deadline_fails_the_job() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 4);
    let mut new = new_job(JobKind::Export, 3);
    new.deadline = Some(t0() + Duration::from_secs(60));
    let job = new.id;
    store.create_job(new, t0()).await.expect("create");
    let plan = claim_section_plan(&store, job).await;
    store
        .complete(
            plan.id,
            plan.lease,
            Completion {
                next: fan_out(TaskPhase::Extract, &[1], "extract.light"),
                ..Completion::default()
            },
            t0(),
        )
        .await
        .expect("plan");
    let task = claim_extract(&store, t0()).await;
    store
        .fail(
            task.id,
            task.lease,
            FailureKind::NotReady,
            "export pending",
            Some(t0() + Duration::from_secs(120)),
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(status(&store, job).await, JobStatus::Failed);
    let error = store.job(job).await.expect("read").expect("job").error;
    assert!(
        error
            .as_deref()
            .is_some_and(|e| e.contains("deferral limit")),
        "{error:?}"
    );
}

#[tokio::test]
async fn a_transient_retry_waits_for_the_later_of_backoff_and_hint() {
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 4);
    job_with_extracts(&store, &[1], "extract.light").await;
    let task = claim_extract(&store, t0()).await;
    let hint = t0() + Duration::from_secs(30);
    store
        .fail(
            task.id,
            task.lease,
            FailureKind::Transient,
            "rate limited",
            Some(hint),
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(
        retry_state(&pool, task.id).await,
        ("queued".to_owned(), 1, 0, hint)
    );

    // A hint shorter than the backoff does not shorten it.
    let again = claim_extract(&store, hint).await;
    store
        .fail(
            again.id,
            again.lease,
            FailureKind::Transient,
            "rate limited",
            Some(hint),
            hint,
        )
        .await
        .expect("fail");
    let (_, attempts, _, available_at) = retry_state(&pool, task.id).await;
    assert_eq!(attempts, 2);
    assert_eq!(available_at, hint + PgStoreConfig::default().retry_base * 2);
}

async fn status(store: &PgJobStore, job: JobId) -> JobStatus {
    store.job(job).await.expect("read").expect("job").status
}

/// Both notification waits together leave a two-connection pool a connection for work: the event
/// listener has its own.
#[tokio::test]
async fn the_event_listener_takes_no_work_connection() {
    let fresh = support::fresh_pool().await;
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(2))
        .connect_with((*fresh.connect_options()).clone())
        .await
        .expect("small pool");
    let store = store(pool, 1);
    store.wait_for_work(Duration::from_millis(50)).await;
    tabula_core::EventOutbox::wait_for_events(&store, Duration::from_millis(50)).await;
    let endpoint = tabula_core::EndpointId::new("hooks").expect("endpoint id");
    let cursor = tabula_core::EventOutbox::lock_endpoint(&store, &endpoint)
        .await
        .expect("a work connection is left")
        .expect("no one else holds the endpoint");
    cursor.commit().await.expect("commit");
}

/// A restriction committed while an older transaction still runs is held back, and the page
/// says so, until that transaction ends.
#[tokio::test]
async fn the_feed_says_when_it_holds_a_change_back() {
    use tabula_core::{
        NewRestriction, Purpose, RestrictionBasis, RestrictionFeed, RestrictionStore, SubjectRef,
    };
    let pool = support::fresh_pool().await;
    let store = store(pool.clone(), 1);
    let mut older = pool.begin().await.expect("begin");
    sqlx::query("SELECT pg_current_xact_id()")
        .execute(&mut *older)
        .await
        .expect("take a transaction id");
    let new = NewRestriction::new(
        SubjectRef::new("held").expect("valid subject"),
        Purpose::new("ads").expect("valid purpose"),
        RestrictionBasis::Restriction,
    );
    let mut tx = RestrictionStore::begin(&store).await.expect("begin");
    let id = store
        .restrict(tx.as_mut(), &new, t0())
        .await
        .expect("restrict");
    RestrictionStore::commit(&store, tx).await.expect("commit");

    let page = store
        .restriction_changes(None, None, 100)
        .await
        .expect("changes");
    assert!(page.changes.is_empty(), "behind the older transaction");
    assert!(page.held_back);

    older.commit().await.expect("commit");
    // Transactions of other tests on the same server may hold it back a little longer.
    let mut page = page;
    for _ in 0..50 {
        page = store
            .restriction_changes(None, None, 100)
            .await
            .expect("changes");
        if !page.held_back {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(!page.held_back);
    assert_eq!(
        page.changes
            .iter()
            .map(|c| c.restriction.id)
            .collect::<Vec<_>>(),
        vec![id]
    );
}
