//! Integration tests for artifacts, tickets and the resume of a failed assembly. Needs Docker.
#![cfg(feature = "integration")]

mod support;

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use secrecy::SecretBox;
use sqlx::PgPool;
use tabula_core::SubjectIdentifiers;
use tabula_core::{
    ArtifactId, ArtifactStore, ClaimedTask, Completion, FailureKind, Heartbeat, JobId, JobKind,
    JobStatus, JobStore, MintOutcome, Minted, NewArtifact, NewJob, PurgeReason, ReapReport, Settle,
    StoreError, StoreId, SubjectRef, TaskClass, TaskPhase, TenantId, Ticket, TicketDigest,
    TicketHasher, TicketScheme, TicketStore, VolumeRef, WorkerId, WorkerProfile, WrappedKey,
};
use tabula_store_pg::{PgJobStore, PgStoreConfig, ResumeReport};
use time::OffsetDateTime;

const TTL: Duration = Duration::from_secs(60);
const PENDING: &str = "archive pending";
const GONE: &str = "parts are gone";

fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("valid timestamp")
}

fn at(secs: i64) -> OffsetDateTime {
    t0() + time::Duration::seconds(secs)
}

fn subject(name: &str) -> SubjectRef {
    SubjectRef::new(name).expect("subject")
}

fn artifact(volume: u32) -> NewArtifact {
    NewArtifact {
        id: ArtifactId::new(),
        volume,
        store: StoreId::default_store(),
        blob_key: format!("jobs/j/archive/l/volume-{volume:03}.zip.enc"),
        format: tabula_core::DeliveryFormat::Sealed,
        wrapped_key: WrappedKey {
            key_id: "k1".to_owned(),
            bytes: vec![1, 2, 3],
        },
        sha256: "a".repeat(64),
        bytes: 10,
        expires_at: at(3600),
        max_downloads: 2,
    }
}

async fn setup() -> (PgPool, Arc<PgJobStore>) {
    let pool = support::fresh_pool().await;
    let store = PgJobStore::new(pool.clone(), PgStoreConfig::default());
    (pool, Arc::new(store))
}

async fn claim(store: &PgJobStore, phase: TaskPhase) -> ClaimedTask {
    let task = try_claim(store).await.expect("a task is queued");
    assert_eq!(task.phase, phase);
    task
}

async fn try_claim(store: &PgJobStore) -> Option<ClaimedTask> {
    let profile = WorkerProfile {
        classes: vec![TaskClass::new("control").expect("class")],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 1000,
        lease: Duration::from_secs(30),
    };
    let worker = WorkerId::new("w").expect("worker");
    store.claim(&worker, &profile, t0()).await.expect("claim")
}

/// Creates an export whose empty plan has run, and claims its assemble task.
async fn assembling(store: &PgJobStore) -> ClaimedTask {
    assembling_for(store, "a").await
}

async fn assembling_for(store: &PgJobStore, name: &str) -> ClaimedTask {
    let job = NewJob {
        id: JobId::new(),
        kind: JobKind::Export,
        subject: Some(subject(name)),
        identifiers: SubjectIdentifiers::new(),
        region: None,
        external_ref: "request-1".to_owned(),
        priority: 0,
        deadline: None,
        as_of: t0(),
        options: serde_json::json!({}),
        max_attempts: 3,
        singleton_class: TaskClass::new("control").expect("class"),
    };
    store.create_job(job, t0()).await.expect("create");
    let plan = claim(store, TaskPhase::Plan).await;
    complete(store, &plan, Vec::new()).await;
    claim(store, TaskPhase::Assemble).await
}

async fn complete(store: &PgJobStore, task: &ClaimedTask, artifacts: Vec<NewArtifact>) -> Settle {
    let done = Completion {
        artifacts,
        ..Completion::default()
    };
    store
        .complete(task.id, task.lease, done, t0())
        .await
        .expect("complete")
}

/// A finished export with two volumes, its delivery still queued.
async fn exported(store: &PgJobStore) -> JobId {
    let task = assembling(store).await;
    let settled = complete(store, &task, vec![artifact(1), artifact(2)]).await;
    assert_eq!(settled, Settle::Applied);
    task.job_id
}

async fn status(store: &PgJobStore, job: JobId) -> JobStatus {
    store.job(job).await.expect("read").expect("job").status
}

/// A distinct, well-formed digest per label (labels up to 15 bytes).
fn digest_of(label: &str) -> TicketDigest {
    let n = label
        .bytes()
        .fold(0u128, |acc, b| acc * 257 + u128::from(b) + 1);
    TicketDigest::new(format!("{n:064x}")).expect("digest")
}

async fn mint(store: &PgJobStore, job: JobId, volume: u32, label: &str) -> MintOutcome {
    store
        .mint_ticket(job, volume, &subject("a"), &digest_of(label), TTL, t0())
        .await
        .expect("mint")
}

/// Redeems a fresh ticket `times` times.
async fn download(store: &PgJobStore, job: JobId, times: usize) {
    for i in 0..times {
        let digest = format!("download-{i}");
        assert_eq!(mint(store, job, 1, &digest).await, MintOutcome::Minted);
        let grant = store
            .redeem_ticket(&digest_of(&digest), t0())
            .await
            .expect("redeem");
        assert!(grant.is_some());
    }
}

#[tokio::test]
async fn completing_the_assembly_ends_the_job_and_queues_its_delivery() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    assert_eq!(status(&store, job).await, JobStatus::Succeeded);
    let volumes = store.artifacts(&[job]).await.expect("artifacts");
    assert_eq!(volumes[&job].len(), 2);

    // Neither the reap nor a heartbeat may treat the delivery as a task of an ended job.
    let report = store.reap(t0()).await.expect("reap");
    assert_eq!(report, ReapReport::default());
    let deliver = claim(&store, TaskPhase::Deliver).await;
    let beat = store
        .heartbeat(deliver.id, deliver.lease, TTL, t0())
        .await
        .expect("heartbeat");
    assert_eq!(beat, Heartbeat::Extended);
    store
        .fail(
            deliver.id,
            deliver.lease,
            FailureKind::Transient,
            "bus",
            None,
            t0(),
        )
        .await
        .expect("fail");
    let before = store.job_summary(job).await.expect("read").expect("job");
    assert_eq!(before.delivered_at, None);

    // Let the retry's backoff pass, then deliver.
    let profile = WorkerProfile {
        classes: vec![TaskClass::new("control").expect("class")],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 1000,
        lease: Duration::from_secs(30),
    };
    let worker = WorkerId::new("w").expect("worker");
    let retried = store
        .claim(&worker, &profile, at(600))
        .await
        .expect("claim")
        .expect("the delivery is retried");
    store
        .complete(retried.id, retried.lease, Completion::default(), at(600))
        .await
        .expect("complete");
    let after = store.job_summary(job).await.expect("read").expect("job");
    assert_eq!(after.record.status, JobStatus::Succeeded);
    assert_eq!(after.delivered_at, Some(at(600)));
    assert_eq!(after.finished_at, before.finished_at);
}

/// Pins a lost export: a notification that cannot be sent must not fail a job whose volumes are
/// recorded and downloadable.
#[tokio::test]
async fn a_delivery_that_fails_for_good_leaves_the_job_succeeded() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    let deliver = claim(&store, TaskPhase::Deliver).await;
    store
        .fail(
            deliver.id,
            deliver.lease,
            FailureKind::Permanent,
            "no",
            None,
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(status(&store, job).await, JobStatus::Succeeded);
    assert_eq!(mint(&store, job, 1, "d").await, MintOutcome::Minted);
}

/// Pins a half-recorded export: artifacts without a finished job, or a finished job without
/// artifacts. The fault hits the job update, after the artifacts were inserted.
#[tokio::test]
async fn artifacts_and_the_job_transition_commit_together() {
    let (pool, store) = setup().await;
    let task = assembling(&store).await;
    for sql in [
        "CREATE FUNCTION tabula.fault() RETURNS trigger LANGUAGE plpgsql AS
         $$ BEGIN RAISE EXCEPTION 'injected'; END $$",
        "CREATE TRIGGER fault BEFORE UPDATE ON tabula.jobs FOR EACH ROW
         WHEN (NEW.status = 'succeeded') EXECUTE FUNCTION tabula.fault()",
    ] {
        sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&pool)
            .await
            .expect("fault");
    }
    let done = Completion {
        artifacts: vec![artifact(1)],
        ..Completion::default()
    };
    let result = store.complete(task.id, task.lease, done, t0()).await;
    assert!(matches!(result, Err(StoreError::Backend(_))));
    assert_eq!(status(&store, task.job_id).await, JobStatus::Running);
    let volumes = store.artifacts(&[task.job_id]).await.expect("artifacts");
    assert!(!volumes.contains_key(&task.job_id));

    sqlx::query("DROP TRIGGER fault ON tabula.jobs")
        .execute(&pool)
        .await
        .expect("drop");
    let settled = complete(&store, &task, vec![artifact(1)]).await;
    assert_eq!(settled, Settle::Applied);
}

/// Pins a cancelled export that turns up anyway: volumes finished after the cancel are refused,
/// and the worker is told so it deletes them.
#[tokio::test]
async fn a_job_cancelled_during_assembly_records_no_artifacts() {
    let (_, store) = setup().await;
    let task = assembling(&store).await;
    let cancelled = store.cancel_or_purge(task.job_id, PENDING, t0()).await;
    assert_eq!(cancelled, Ok((JobStatus::Running, 0)));
    let settled = complete(&store, &task, vec![artifact(1)]).await;
    assert_eq!(settled, Settle::LeaseLost);
    assert_eq!(status(&store, task.job_id).await, JobStatus::Cancelled);
    assert!(
        store
            .artifacts(&[task.job_id])
            .await
            .expect("read")
            .is_empty()
    );
}

/// Fails an assembly the way a worker without packaging did.
async fn archive_pending(store: &PgJobStore, name: &str) -> JobId {
    let task = assembling_for(store, name).await;
    store
        .fail(
            task.id,
            task.lease,
            FailureKind::Permanent,
            PENDING,
            None,
            t0(),
        )
        .await
        .expect("fail");
    task.job_id
}

/// Pins a duplicate assembly: several workers start at once and each resumes, yet every job gets
/// one assemble task, and a job that failed for another reason gets none.
#[tokio::test]
async fn resuming_queues_exactly_one_assemble_task_per_job() {
    let (pool, store) = setup().await;
    let first = archive_pending(&store, "a").await;
    let second = archive_pending(&store, "b").await;
    let other = assembling_for(&store, "c").await;
    store
        .fail(
            other.id,
            other.lease,
            FailureKind::Permanent,
            "disk",
            None,
            t0(),
        )
        .await
        .expect("fail");

    let mut calls = tokio::task::JoinSet::new();
    for _ in 0..4 {
        let store = Arc::clone(&store);
        calls.spawn(async move { store.resume_failed_assembly(PENDING, GONE, t0()).await });
    }
    let mut resumed = 0;
    while let Some(call) = calls.join_next().await {
        resumed += call.expect("join").expect("resume").resumed;
    }
    assert_eq!(resumed, 2);
    for job in [first, second] {
        assert_eq!(status(&store, job).await, JobStatus::Running);
        let tasks: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tabula.tasks WHERE job_id = $1 AND phase = 'assemble'",
        )
        .bind(job.as_uuid())
        .fetch_one(&pool)
        .await
        .expect("count");
        assert_eq!(tasks, 1);
    }
    assert_eq!(status(&store, other.job_id).await, JobStatus::Failed);
    for _ in 0..2 {
        let task = claim(&store, TaskPhase::Assemble).await;
        assert_eq!(task.attempts, 1);
        complete(&store, &task, vec![artifact(1)]).await;
    }
    let left = store.resume_failed_assembly(PENDING, GONE, t0()).await;
    assert_eq!(left, Ok(ResumeReport::default()));
}

#[tokio::test]
async fn a_job_whose_parts_were_swept_is_not_resumed() {
    let (pool, store) = setup().await;
    let job = archive_pending(&store, "a").await;
    sqlx::query("UPDATE tabula.jobs SET blob_sweeps = 1")
        .execute(&pool)
        .await
        .expect("sweep");
    let report = store.resume_failed_assembly(PENDING, GONE, t0()).await;
    assert_eq!(
        report,
        Ok(ResumeReport {
            resumed: 0,
            expired: 1
        })
    );
    let record = store.job(job).await.expect("read").expect("job");
    assert_eq!(record.status, JobStatus::Failed);
    assert_eq!(record.error.as_deref(), Some(GONE));
}

/// Pins ticket replay: of any number of concurrent redemptions, one gets the download.
#[tokio::test]
async fn a_ticket_is_redeemed_once() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    assert_eq!(mint(&store, job, 2, "d").await, MintOutcome::Minted);
    let mut calls = tokio::task::JoinSet::new();
    for _ in 0..8 {
        let store = Arc::clone(&store);
        calls.spawn(async move { store.redeem_ticket(&digest_of("d"), t0()).await });
    }
    let mut grants = Vec::new();
    while let Some(call) = calls.join_next().await {
        grants.extend(call.expect("join").expect("redeem"));
    }
    assert_eq!(grants.len(), 1);
    assert_eq!((grants[0].job, grants[0].volume), (job, 2));
    assert_eq!(grants[0].subject, subject("a"));
    let volumes = store.artifacts(&[job]).await.expect("artifacts");
    assert_eq!(volumes[&job][1].downloads_left, 1);
    assert_eq!(volumes[&job][1].first_download_at, Some(t0()));
    assert_eq!(volumes[&job][0].downloads_left, 2);
}

#[tokio::test]
async fn an_expired_ticket_is_spent_without_a_download() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    mint(&store, job, 1, "d").await;
    assert_eq!(store.redeem_ticket(&digest_of("d"), at(60)).await, Ok(None));
    assert_eq!(store.redeem_ticket(&digest_of("d"), t0()).await, Ok(None));
    let volumes = store.artifacts(&[job]).await.expect("artifacts");
    assert_eq!(volumes[&job][0].downloads_left, 2);
}

/// Pins reaching another person's export by its id: a foreign job looks like a missing one.
#[tokio::test]
async fn a_ticket_for_another_subjects_job_looks_like_a_missing_job() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    let foreign = store
        .mint_ticket(job, 1, &subject("b"), &digest_of("d"), TTL, t0())
        .await;
    assert_eq!(foreign, Ok(MintOutcome::NotFound));
    assert_eq!(
        mint(&store, JobId::new(), 1, "d").await,
        MintOutcome::NotFound
    );
    assert_eq!(mint(&store, job, 3, "d").await, MintOutcome::NotFound);
    assert_eq!(
        mint(&store, job, u32::MAX, "d").await,
        MintOutcome::NotFound
    );
}

/// Pins a purge that leaves the data readable: after it the wrapped key is gone, tickets already
/// minted are worthless, and no new one can be minted.
#[tokio::test]
async fn a_purge_shreds_the_key_and_voids_tickets() {
    let (pool, store) = setup().await;
    let job = exported(&store).await;
    mint(&store, job, 1, "d").await;
    let purged = store.cancel_or_purge(job, PENDING, t0()).await;
    assert_eq!(purged, Ok((JobStatus::Succeeded, 2)));
    assert_eq!(store.redeem_ticket(&digest_of("d"), t0()).await, Ok(None));
    assert_eq!(mint(&store, job, 1, "e").await, MintOutcome::Unavailable);
    let keys: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tabula.artifacts WHERE wrapped_key IS NOT NULL")
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(keys, 0);
    // The blobs are still the sweeper's to delete, and an orphan check must leave them to it.
    let claims = store.claim_purges(TTL, TTL, t0(), 10).await.expect("claim");
    assert_eq!(claims.len(), 2);
    assert!(claims.iter().all(|c| c.reason == PurgeReason::Requested));
    let key = artifact(1).blob_key;
    let mut lock = store.lock_orphans().await.expect("lock").expect("free");
    assert_eq!(
        lock.unreferenced(&StoreId::default_store(), &[key], t0())
            .await,
        Ok(Vec::new())
    );
}

#[tokio::test]
async fn an_expired_or_exhausted_artifact_mints_no_ticket() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    download(&store, job, 2).await;
    assert_eq!(mint(&store, job, 1, "d").await, MintOutcome::Unavailable);
    assert_eq!(mint(&store, job, 2, "d").await, MintOutcome::Minted);
    let late = store
        .mint_ticket(job, 2, &subject("a"), &digest_of("e"), TTL, at(3600))
        .await;
    assert_eq!(late, Ok(MintOutcome::Unavailable));
}

#[tokio::test]
async fn a_lost_purge_claim_cannot_finish() {
    let (_, store) = setup().await;
    exported(&store).await;
    let first = store
        .claim_purges(TTL, TTL, at(3600), 10)
        .await
        .expect("claim");
    assert_eq!(first.len(), 2);
    let none = store
        .claim_purges(TTL, TTL, at(3600), 10)
        .await
        .expect("claim");
    assert!(none.is_empty(), "a live claim is exclusive");
    let second = store
        .claim_purges(TTL, TTL, at(3660), 10)
        .await
        .expect("claim");
    assert_eq!(second.len(), 2);
    assert_eq!(store.finish_purge(&first[0], at(3661)).await, Ok(false));
    assert_eq!(store.finish_purge(&second[0], at(3661)).await, Ok(true));
    assert_eq!(store.finish_purge(&second[0], at(3661)).await, Ok(false));
}

#[tokio::test]
async fn blobs_of_an_active_job_are_never_orphans() {
    let (_, store) = setup().await;
    let task = assembling(&store).await;
    let key = format!("jobs/{}/archive/x/volume-001.zip.enc", task.job_id);
    let stray = "jobs/unknown/archive/x".to_owned();
    let keys = [key.clone(), stray.clone()];
    let mut lock = store.lock_orphans().await.expect("lock").expect("free");
    assert_eq!(
        lock.unreferenced(&StoreId::default_store(), &keys, t0())
            .await,
        Ok(vec![stray])
    );
    store.cancel_job(task.job_id, t0()).await.expect("cancel");
    let left = lock
        .unreferenced(&StoreId::default_store(), &keys, t0())
        .await
        .expect("unreferenced");
    assert!(left.contains(&key));
}

/// Pins the orphan check on a pool of one connection: it runs on the lock's own connection, so
/// it does not wait for a second one while the lock holds the only one.
#[tokio::test]
async fn the_orphan_check_needs_no_second_connection() {
    let (pool, _) = setup().await;
    let options = pool.connect_options().as_ref().clone();
    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with(options)
        .await
        .expect("single-connection pool");
    let store = PgJobStore::new(single, PgStoreConfig::default());
    let mut lock = store.lock_orphans().await.expect("lock").expect("free");
    let stray = "jobs/unknown/archive/x".to_owned();
    assert_eq!(
        lock.unreferenced(
            &StoreId::default_store(),
            std::slice::from_ref(&stray),
            t0()
        )
        .await,
        Ok(vec![stray])
    );
}

/// Pins an artifact purged while the orphan pass ran: its blob, deleted after the listing saw
/// it, is not counted as an orphan as well.
#[tokio::test]
async fn a_blob_purged_after_the_listing_is_no_orphan() {
    let (_, store) = setup().await;
    exported(&store).await;
    let claims = store
        .claim_purges(TTL, TTL, at(3600), 10)
        .await
        .expect("claim");
    let listed_at = at(3600);
    assert_eq!(store.finish_purge(&claims[0], at(3601)).await, Ok(true));
    let key = claims[0].blob_key.clone();
    let mut lock = store.lock_orphans().await.expect("lock").expect("free");
    assert_eq!(
        lock.unreferenced(
            &StoreId::default_store(),
            std::slice::from_ref(&key),
            listed_at
        )
        .await,
        Ok(Vec::new())
    );
    assert_eq!(
        lock.unreferenced(
            &StoreId::default_store(),
            std::slice::from_ref(&key),
            at(3602)
        )
        .await,
        Ok(vec![key])
    );
}

#[tokio::test]
async fn the_orphan_lock_is_exclusive_until_dropped() {
    let (_, store) = setup().await;
    let held = store.lock_orphans().await.expect("lock");
    assert!(held.is_some());
    assert!(store.lock_orphans().await.expect("lock").is_none());
    drop(held);
    let mut retaken = false;
    for _ in 0..50 {
        retaken = store.lock_orphans().await.expect("lock").is_some();
        if retaken {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(retaken, "dropping the lock releases it");
}

/// A queued export of subject `a` for `external_ref`, created at `created`.
async fn export_for(store: &PgJobStore, external_ref: &str, created: OffsetDateTime) -> JobId {
    let job = NewJob {
        id: JobId::new(),
        kind: JobKind::Export,
        subject: Some(subject("a")),
        identifiers: SubjectIdentifiers::new(),
        region: None,
        external_ref: external_ref.to_owned(),
        priority: 0,
        deadline: None,
        as_of: created,
        options: serde_json::json!({}),
        max_attempts: 3,
        singleton_class: TaskClass::new("control").expect("class"),
    };
    let id = job.id;
    store.create_job(job, created).await.expect("create");
    id
}

/// Pins the order: of two jobs for one request the newer is found, whichever was created first
/// in the table, and each request gets its own.
#[tokio::test]
async fn the_newest_job_of_each_request_is_found() {
    let (_, store) = setup().await;
    let newer = export_for(&store, "request-1", at(10)).await;
    let _older = export_for(&store, "request-1", at(0)).await;
    let second = export_for(&store, "request-2", at(5)).await;
    let refs = ["request-1".to_owned(), "request-2".to_owned()];
    let found = store
        .latest_jobs_for_refs(&TenantId::default(), JobKind::Export, &refs)
        .await
        .expect("find");
    let ids: Vec<JobId> = found.iter().map(|j| j.record.id).collect();
    assert_eq!(ids, [newer, second]);
}

/// Pins two exports of one person running at once: only their newest waiting job is resumed, and
/// none while another export is active.
#[tokio::test]
async fn resuming_keeps_one_active_export_per_subject() {
    let (_, store) = setup().await;
    let older = archive_pending(&store, "a").await;
    let newer = archive_pending(&store, "a").await;
    let blocked = archive_pending(&store, "b").await;
    let active = assembling_for(&store, "b").await;
    let report = store.resume_failed_assembly(PENDING, GONE, t0()).await;
    assert_eq!(
        report,
        Ok(ResumeReport {
            resumed: 1,
            expired: 2
        })
    );
    assert_eq!(status(&store, newer).await, JobStatus::Running);
    assert_eq!(status(&store, active.job_id).await, JobStatus::Running);
    for job in [older, blocked] {
        assert_eq!(status(&store, job).await, JobStatus::Failed);
    }
}

/// Pins a deleted export coming back: a job deleted while it waits for packaging must not be
/// built and announced by the next resume.
#[tokio::test]
async fn a_waiting_job_that_was_deleted_is_not_resumed() {
    let (_, store) = setup().await;
    let job = archive_pending(&store, "a").await;
    let ended = store.cancel_or_purge(job, PENDING, t0()).await;
    assert_eq!(ended, Ok((JobStatus::Running, 0)));
    let report = store.resume_failed_assembly(PENDING, GONE, t0()).await;
    assert_eq!(report, Ok(ResumeReport::default()));
    assert_eq!(status(&store, job).await, JobStatus::Cancelled);
}

/// Pins an expired volume that stays decryptable while its blob cannot be deleted: claiming the
/// purge already drops the key. A download redeemed just before the expiry delays the claim.
#[tokio::test]
async fn claiming_a_purge_shreds_the_key_after_the_drain() {
    let (pool, store) = setup().await;
    let job = exported(&store).await;
    download(&store, job, 1).await;
    sqlx::query("UPDATE tabula.artifacts SET expires_at = $1")
        .bind(at(1))
        .execute(&pool)
        .await
        .expect("expire");
    let early = store
        .claim_purges(TTL, TTL, at(2), 10)
        .await
        .expect("claim");
    assert_eq!(early.iter().map(|c| c.volume).collect::<Vec<_>>(), [2]);
    // Only the claimed volume lost its key; the one still draining keeps it.
    let keyed: Vec<i32> = sqlx::query_scalar(
        "SELECT volume FROM tabula.artifacts WHERE wrapped_key IS NOT NULL ORDER BY volume",
    )
    .fetch_all(&pool)
    .await
    .expect("keyed");
    assert_eq!(keyed, [1]);
    let later = store
        .claim_purges(TTL, TTL, at(61), 10)
        .await
        .expect("claim");
    assert_eq!(later.iter().map(|c| c.volume).collect::<Vec<_>>(), [1]);
    let keys: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tabula.artifacts WHERE wrapped_key IS NOT NULL")
            .fetch_one(&pool)
            .await
            .expect("count");
    assert_eq!(keys, 0);
}

/// Pins a sweep that was listed before a resume and recorded after it.
#[tokio::test]
async fn a_sweep_of_a_job_that_runs_again_is_not_recorded() {
    let (pool, store) = setup().await;
    archive_pending(&store, "a").await;
    let due = store.blob_sweeps_due(TTL, at(60), 10).await.expect("due");
    store
        .resume_failed_assembly(PENDING, GONE, at(60))
        .await
        .expect("resume");
    // The worker reserves the sweep before deleting anything, and the resumed job refuses it,
    // so its parts stay for the assembly.
    assert_eq!(
        store
            .begin_blob_sweep(due[0], Duration::from_secs(600), at(61))
            .await,
        Ok(false)
    );
    store
        .record_blob_sweep(due[0], at(61))
        .await
        .expect("record");
    let sweeps: i32 = sqlx::query_scalar("SELECT blob_sweeps FROM tabula.jobs")
        .fetch_one(&pool)
        .await
        .expect("count");
    assert_eq!(sweeps, 0);
}

/// Pins the other order: once a sweep is reserved the job is never resumed, even while the
/// delete has yet to finish or is retried after failing.
#[tokio::test]
async fn a_job_whose_sweep_began_is_not_resumed() {
    let (_, store) = setup().await;
    let job = archive_pending(&store, "a").await;
    let due = store.blob_sweeps_due(TTL, at(60), 10).await.expect("due");
    assert_eq!(
        store
            .begin_blob_sweep(due[0], Duration::from_secs(600), at(60))
            .await,
        Ok(true)
    );
    let report = store.resume_failed_assembly(PENDING, GONE, at(61)).await;
    assert_eq!(
        report,
        Ok(ResumeReport {
            resumed: 0,
            expired: 1
        })
    );
    assert_eq!(status(&store, job).await, JobStatus::Failed);
}

/// Pins a resume after a newer export of the same person already succeeded: the older one
/// keeps its failure instead of producing a second export.
#[tokio::test]
async fn a_job_with_a_newer_finished_export_is_not_resumed() {
    let (_, store) = setup().await;
    let older = archive_pending(&store, "a").await;
    let newer = exported(&store).await;
    let report = store.resume_failed_assembly(PENDING, GONE, t0()).await;
    assert_eq!(
        report,
        Ok(ResumeReport {
            resumed: 0,
            expired: 1
        })
    );
    assert_eq!(status(&store, older).await, JobStatus::Failed);
    assert_eq!(status(&store, newer).await, JobStatus::Succeeded);
}

/// Pins a withdrawn export whose delivery was still queued: the subject is not told about an
/// export that can no longer be opened.
#[tokio::test]
async fn purging_an_export_cancels_its_queued_delivery() {
    let (pool, store) = setup().await;
    let job = exported(&store).await;
    store
        .cancel_or_purge(job, PENDING, t0())
        .await
        .expect("purge");
    let deliver: String = sqlx::query_scalar(
        "SELECT status FROM tabula.tasks WHERE job_id = $1 AND phase = 'deliver'",
    )
    .bind(job.as_uuid())
    .fetch_one(&pool)
    .await
    .expect("deliver");
    assert_eq!(deliver, "cancelled");
    assert!(try_claim(&store).await.is_none());
}

/// Pins a withdrawn export whose delivery was already leased: its heartbeat stops it, and a
/// transient failure, a release or an expired lease cancels it instead of putting it back in
/// the queue for another notification.
#[tokio::test]
async fn a_leased_delivery_of_a_withdrawn_export_is_never_requeued() {
    for settle in ["fail", "release", "reap"] {
        let (pool, store) = setup().await;
        let job = exported(&store).await;
        let deliver = try_claim(&store).await.expect("delivery is queued");
        assert_eq!((deliver.job_id, deliver.phase), (job, TaskPhase::Deliver));
        store
            .cancel_or_purge(job, PENDING, t0())
            .await
            .expect("purge");
        assert_eq!(
            store
                .heartbeat(deliver.id, deliver.lease, Duration::from_secs(30), t0())
                .await
                .expect("heartbeat"),
            Heartbeat::Cancelled,
            "{settle}"
        );
        match settle {
            "fail" => {
                store
                    .fail(
                        deliver.id,
                        deliver.lease,
                        FailureKind::Transient,
                        "smtp",
                        None,
                        t0(),
                    )
                    .await
                    .expect("fail");
            }
            "release" => {
                store
                    .release(deliver.id, deliver.lease, t0())
                    .await
                    .expect("release");
            }
            _ => {
                store.reap(at(31)).await.expect("reap");
            }
        }
        let status: String = sqlx::query_scalar("SELECT status FROM tabula.tasks WHERE id = $1")
            .bind(deliver.id.as_uuid())
            .fetch_one(&pool)
            .await
            .expect("status");
        assert_eq!(status, "cancelled", "{settle}");
        assert!(try_claim(&store).await.is_none(), "{settle}");
        assert_eq!(
            store.job(job).await.expect("read").expect("job").status,
            JobStatus::Succeeded,
            "{settle}"
        );
    }
}

/// Pins concurrent redemptions committing out of order: the later download time is kept, so
/// the drain is measured from it.
#[tokio::test]
async fn the_last_download_time_never_moves_back() {
    let (pool, store) = setup().await;
    let job = exported(&store).await;
    for (digest, when) in [("late", at(20)), ("early", at(10))] {
        assert_eq!(
            store
                .mint_ticket(job, 1, &subject("a"), &digest_of(digest), TTL, t0())
                .await,
            Ok(MintOutcome::Minted)
        );
        let grant = store
            .redeem_ticket(&digest_of(digest), when)
            .await
            .expect("redeem");
        assert!(grant.is_some());
    }
    let last: Option<OffsetDateTime> =
        sqlx::query_scalar("SELECT last_download_at FROM tabula.artifacts WHERE volume = 1")
            .fetch_one(&pool)
            .await
            .expect("last");
    assert_eq!(last, Some(at(20)));
}

fn hmac(byte: u8) -> TicketScheme {
    TicketScheme::hmac(SecretBox::new(vec![byte; 32].into_boxed_slice())).expect("key")
}

async fn mint_with(hasher: &TicketHasher, store: &PgJobStore, job: JobId) -> Ticket {
    let volume = VolumeRef {
        job,
        volume: 1,
        subject: &subject("a"),
    };
    match hasher.mint(store, volume, TTL, t0()).await.expect("mint") {
        Minted::Ticket(ticket) => ticket,
        other => panic!("not minted: {other:?}"),
    }
}

#[tokio::test]
async fn a_ticket_minted_before_a_scheme_switch_still_redeems_once() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    let before = TicketHasher::default();
    let old = mint_with(&before, &store, job).await;

    let after = TicketHasher::new(hmac(1), Some(TicketScheme::Sha256));
    let new = mint_with(&after, &store, job).await;
    assert!(
        before
            .redeem(store.as_ref(), &new, t0())
            .await
            .expect("redeem")
            .is_none(),
        "the old scheme does not know the new ticket"
    );
    let grant = after
        .redeem(store.as_ref(), &old, t0())
        .await
        .expect("redeem");
    assert_eq!(grant.map(|g| g.job), Some(job));
    assert_eq!(after.redeem(store.as_ref(), &old, t0()).await, Ok(None));

    let rotated = TicketHasher::new(hmac(2), Some(hmac(1)));
    let grant = rotated
        .redeem(store.as_ref(), &new, t0())
        .await
        .expect("redeem");
    assert_eq!(grant.map(|g| g.volume), Some(1));
}

#[tokio::test]
async fn a_minted_ticket_is_not_its_digest() {
    let (pool, store) = setup().await;
    let job = exported(&store).await;
    let hasher = TicketHasher::default();
    let ticket = mint_with(&hasher, &store, job).await;
    let stored: Vec<String> = sqlx::query_scalar!("SELECT digest FROM tabula.download_tickets")
        .fetch_all(&pool)
        .await
        .expect("read");
    assert_eq!(stored, vec![hasher.digest(&ticket).as_str().to_owned()]);
    assert_ne!(stored[0], ticket.expose());
}

#[tokio::test]
async fn a_subject_of_another_tenant_gets_no_ticket() {
    let (_, store) = setup().await;
    let job = exported(&store).await;
    let elsewhere =
        SubjectRef::in_tenant(TenantId::new("acme").expect("tenant"), "a").expect("subject");
    let outcome = store
        .mint_ticket(job, 1, &elsewhere, &digest_of("x"), TTL, t0())
        .await;
    assert_eq!(outcome, Ok(MintOutcome::NotFound));
}
