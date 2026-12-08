//! The server's own workers over the catalog, with a remote worker played through the API.

mod support;

use std::num::NonZeroU32;
use std::time::Duration;

use tabula_archive::{ArchiveConfig, Terms};
use tabula_core::{
    BlobStores, GonePolicy, JobId, JobKind, JobStatus, JobStore, NewJob, PlanContext,
    SectionCatalog, SectionErrorKind, SubjectIdentifiers, SubjectRef, TaskClass, WorkerProfile,
};
use tabula_proto::task::v1 as pb;
use tabula_proto::task::v1::task_service_server::TaskService as _;
use tabula_runtime::RuntimeConfig;
use tabula_server::{Engine, EngineConfig, EngineParts, catalog_registries};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

use support::*;

fn engine(f: &Fixture, gone_after: Duration, gone: GonePolicy) -> Engine {
    engine_with(f, gone_after, gone, Duration::from_millis(50))
}

fn engine_with(f: &Fixture, gone_after: Duration, gone: GonePolicy, refresh: Duration) -> Engine {
    let class = |c: &str| TaskClass::new(c).expect("class");
    let profile = WorkerProfile {
        classes: vec![control(), class("light"), class("heavy")],
        concurrency: NonZeroU32::new(4).expect("nonzero"),
        max_task_cost: 100,
        lease: Duration::from_secs(30),
    };
    let runtime = RuntimeConfig {
        poll_max: Duration::from_millis(100),
        ..RuntimeConfig::new(class("light"), class("heavy"), 50)
    };
    let mut config = EngineConfig::new(
        profile,
        runtime,
        ArchiveConfig::new("export", 64 << 20, 1 << 20).expect("archive"),
        Terms {
            ttl: Duration::from_hours(24),
            max_downloads: 3,
        },
    );
    config.refresh = refresh;
    config.gone_after = gone_after;
    config.gone = gone;
    Engine::new(
        EngineParts {
            jobs: f.store.clone(),
            catalog: f.store.clone(),
            blobs: BlobStores::single(f.blobs.clone()),
            keys: f.keys.clone(),
            clock: std::sync::Arc::new(Wall),
            ledger: None,
            resolver: None,
            holds: None,
        },
        config,
    )
    .expect("engine")
}

async fn export(f: &Fixture) -> JobId {
    let job = JobId::new();
    let now = OffsetDateTime::now_utc();
    f.store
        .create_job(
            NewJob {
                id: job,
                kind: JobKind::Export,
                subject: Some(SubjectRef::new("subject-7").expect("subject")),
                identifiers: SubjectIdentifiers::new(),
                region: None,
                external_ref: "r".to_owned(),
                priority: 0,
                deadline: None,
                as_of: now,
                options: serde_json::json!({}),
                max_attempts: 3,
                singleton_class: control(),
            },
            now,
        )
        .await
        .expect("job");
    job
}

/// Plays the remote worker: plans one partition and extracts one row, until `job` ends.
async fn serve(f: &Fixture, job: JobId) -> JobStatus {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let record = f.store.job(job).await.expect("job").expect("present");
        if record.status.is_terminal() {
            return record.status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the job never ended"
        );
        let claimed = f
            .api
            .claim(call(
                BILLING,
                pb::ClaimRequest {
                    classes: vec!["svc.orders".to_owned()],
                    max: 4,
                    wait: Some(prost_types::Duration {
                        seconds: 0,
                        nanos: 100_000_000,
                    }),
                },
            ))
            .await
            .expect("claim")
            .into_inner();
        for task in claimed.tasks {
            let mut done = pb::CompleteRequest {
                task_id: task.task_id.clone(),
                lease_token: task.lease_token.clone(),
                ..pb::CompleteRequest::default()
            };
            match task.phase() {
                pb::Phase::Plan => {
                    done.partitions = vec![pb::Partition {
                        bounds: "{}".to_owned(),
                        cost: 1,
                    }];
                }
                pb::Phase::Extract => {
                    f.api
                        .append_rows(call(
                            BILLING,
                            pb::AppendRowsRequest {
                                task_id: task.task_id.clone(),
                                lease_token: task.lease_token.clone(),
                                seq: 0,
                                rows: vec![r#"{"order":1}"#.to_owned()],
                            },
                        ))
                        .await
                        .expect("rows");
                    done.rows = 1;
                }
                _ => {}
            }
            f.api.complete(call(BILLING, done)).await.expect("complete");
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remote_export_is_planned_extracted_and_assembled() {
    let f = fixture();
    f.api
        .register_section(call(BILLING, registration("orders", 1)))
        .await
        .expect("registered");
    let shutdown = CancellationToken::new();
    let running =
        tokio::spawn(engine(&f, Duration::from_hours(1), GonePolicy::Fail).run(shutdown.clone()));
    let job = export(&f).await;
    assert_eq!(serve(&f, job).await, JobStatus::Succeeded);
    assert_eq!(f.store.parts(job).await.expect("parts").len(), 1);
    shutdown.cancel();
    running.await.expect("the engine stops");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_gone_section_fails_its_jobs_or_is_skipped() {
    for (policy, expected) in [
        (GonePolicy::Fail, JobStatus::Failed),
        (GonePolicy::SkipExports, JobStatus::Succeeded),
    ] {
        let f = fixture();
        f.api
            .register_section(call(BILLING, registration("orders", 1)))
            .await
            .expect("registered");
        let shutdown = CancellationToken::new();
        // Unseen for no time at all: gone at the engine's first look.
        let running = tokio::spawn(engine(&f, Duration::ZERO, policy).run(shutdown.clone()));
        let job = export(&f).await;
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let record = loop {
            let record = f.store.job(job).await.expect("job").expect("present");
            if record.status.is_terminal() {
                break record;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "the job never ended"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        assert_eq!(record.status, expected, "{policy:?}: {:?}", record.error);
        if expected == JobStatus::Failed {
            assert!(record.error.unwrap_or_default().contains("gone"));
        }
        shutdown.cancel();
        running.await.expect("the engine stops");
    }
}

/// A section that comes back after its registry was built must not have its tasks settled as
/// gone: the settler only notices the change at the next refresh.
#[tokio::test]
async fn a_section_that_came_back_keeps_its_tasks() {
    let f = fixture();
    f.api
        .register_section(call(BILLING, registration("orders", 1)))
        .await
        .expect("registered");
    let now = OffsetDateTime::now_utc();
    let gone = f.store.mark_gone(now, now).await.expect("marked");
    assert_eq!(gone, vec!["orders".to_owned()]);
    let entries = f.store.sections().await.expect("sections");
    let registries = catalog_registries(
        &entries,
        GonePolicy::Fail,
        f.store.clone(),
        Duration::from_secs(7),
    )
    .expect("registries");
    let section = registries
        .gone
        .get("orders")
        .expect("a gone section")
        .clone();
    let subject = SubjectRef::new("subject-7").expect("subject");
    let cx = PlanContext::new(&subject, now, JobId::new(), CancellationToken::new());

    let still_gone = section.plan(&cx).await.expect_err("gone");
    assert_eq!(still_gone.kind, SectionErrorKind::Permanent);

    // Its service claims again: the catalog has it live, the stale registry does not.
    assert!(f.store.seen("orders", BILLING, now).await.expect("seen"));
    let back = section.plan(&cx).await.expect_err("deferred");
    assert_eq!(back.kind, SectionErrorKind::NotReady, "{}", back.message);
    assert_eq!(back.retry_after, Some(Duration::from_secs(7)));
}

/// A section that finished registering after the workers were built is in the next job's plan,
/// though the engine would not read the catalog again for an hour.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_job_is_planned_with_a_section_that_registered_since() {
    const CRM: &str = "system:serviceaccount:crm:worker";
    let f = fixture();
    f.api
        .register_section(call(BILLING, registration("orders", 1)))
        .await
        .expect("registered");
    let shutdown = CancellationToken::new();
    let running = tokio::spawn(
        engine_with(
            &f,
            Duration::from_hours(1),
            GonePolicy::Fail,
            Duration::from_hours(1),
        )
        .run(shutdown.clone()),
    );
    // Let the engine build its workers on a catalog of `orders` alone.
    tokio::time::sleep(Duration::from_millis(300)).await;
    f.api
        .register_section(call(CRM, registration("contacts", 1)))
        .await
        .expect("registered");
    let job = export(&f).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    let plan = loop {
        assert!(
            tokio::time::Instant::now() < deadline,
            "contacts was never asked to plan"
        );
        let claimed = f
            .api
            .claim(call(
                CRM,
                pb::ClaimRequest {
                    classes: vec!["svc.contacts".to_owned()],
                    max: 1,
                    wait: Some(prost_types::Duration {
                        seconds: 0,
                        nanos: 200_000_000,
                    }),
                },
            ))
            .await
            .expect("claim")
            .into_inner();
        if let Some(task) = claimed.tasks.into_iter().next() {
            break task;
        }
    };
    assert_eq!(plan.phase(), pb::Phase::Plan);
    assert_eq!(plan.job_id, job.to_string());
    shutdown.cancel();
    running.await.expect("the engine stops");
}
