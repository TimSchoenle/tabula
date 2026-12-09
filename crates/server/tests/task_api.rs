//! The task API end to end on the in-memory stores, with ServiceAccount-style JWTs.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use futures::StreamExt as _;
use jsonwebtoken::jwk::JwkSet;
use jsonwebtoken::{EncodingKey, Header};
use secrecy::{SecretSlice, SecretString};
use tabula_archive::{AesKeyRing, PartKey};
use tabula_core::{
    BlobKey, BlobStore, BlobStores, Clock, Completion, JobId, JobKind, JobStatus, JobStore, NewJob,
    NewRestriction, NewTask, Purpose, RestrictionBasis, RestrictionStore, SubjectIdentifiers,
    SubjectRef, TaskClass, TaskId, TaskPhase, WorkerId, WorkerProfile,
};
use tabula_proto::task::v1 as pb;
use tabula_proto::task::v1::task_service_server::TaskService as _;
use tabula_server::{
    GrantKey, JwtAuthenticator, JwtPolicy, Principal, Scope, Scopes, StaticJwks, TaskApi,
    TaskApiConfig, TaskApiParts,
};
use tabula_testkit::memory::{MemoryBlobStore, MemoryStore};
use time::OffsetDateTime;
use tonic::{Code, Request};

const ISSUER: &str = "https://kubernetes.default.svc";
const KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgrAJ+gvF3IDMqMkCS
7elalZB7N4wOB8qIY6EaIVLx4SChRANCAATAyNgvNoorhwg1QyWp/gii7buMg9mc
u9swYD+TUZPovsyQ55ZRlwcZOfQRzXe9p0qTWY+hs7NApfmVomI6kvAF
-----END PRIVATE KEY-----
";
const BILLING: &str = "system:serviceaccount:billing:worker";
const CRM: &str = "system:serviceaccount:crm:worker";

struct Wall;

impl Clock for Wall {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::now_utc()
    }
}

fn jwks() -> JwkSet {
    serde_json::from_value(serde_json::json!({ "keys": [{
        "kty": "EC", "crv": "P-256", "kid": "k1", "alg": "ES256", "use": "sig",
        "x": "wMjYLzaKK4cINUMlqf4Iou27jIPZnLvbMGA_k1GT6L4",
        "y": "zJDnllGXBxk59BHNd72nSpNZj6Gzs0Cl-ZWiYjqS8AU",
    }]}))
    .expect("a key set")
}

fn token(sub: &str, aud: &str) -> String {
    let mut header = Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = Some("k1".to_owned());
    let exp = OffsetDateTime::now_utc().unix_timestamp() + 600;
    let claims = serde_json::json!({ "iss": ISSUER, "aud": aud, "sub": sub, "exp": exp });
    let key = EncodingKey::from_ec_pem(KEY_PEM.as_bytes()).expect("a signing key");
    jsonwebtoken::encode(&header, &claims, &key).expect("signed")
}

fn call<T>(sub: &str, body: T) -> Request<T> {
    let mut request = Request::new(body);
    let value = format!("Bearer {}", token(sub, "tabula"));
    request
        .metadata_mut()
        .insert("authorization", value.parse().expect("metadata"));
    request
}

fn key_ring() -> Arc<AesKeyRing> {
    let key: Vec<u8> = (0..32).collect();
    let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
    Arc::new(AesKeyRing::from_base64("test", [("test", &key)]).expect("ring"))
}

struct Fixture {
    api: TaskApi,
    store: Arc<MemoryStore>,
    blobs: Arc<MemoryBlobStore>,
    keys: Arc<AesKeyRing>,
}

fn fixture() -> Fixture {
    let store = Arc::new(MemoryStore::default());
    let blobs = Arc::new(MemoryBlobStore::new());
    let keys = key_ring();
    let scopes = Scopes::new([
        (Principal::new(BILLING), Scope::new(["orders"])),
        (Principal::new(CRM), Scope::new(["contacts"])),
    ]);
    let api = TaskApi::new(
        TaskApiParts {
            jobs: store.clone(),
            catalog: store.clone(),
            restrictions: store.clone(),
            blobs: BlobStores::single(blobs.clone()),
            keys: keys.clone(),
            auth: Arc::new(JwtAuthenticator::new(
                JwtPolicy::new(ISSUER, "tabula"),
                Arc::new(StaticJwks(jwks())),
            )),
            scopes,
            grants: GrantKey::new(&SecretSlice::from(vec![9u8; 32])).expect("key"),
            clock: Arc::new(Wall),
        },
        TaskApiConfig::default(),
    )
    .expect("api");
    Fixture {
        api,
        store,
        blobs,
        keys,
    }
}

fn registration(name: &str, major: u32) -> pb::RegisterSectionRequest {
    pb::RegisterSectionRequest {
        protocol: Some(pb::ProtocolVersion { major, minor: 0 }),
        sdk: "test".to_owned(),
        section: Some(pb::SectionRegistration {
            name: name.to_owned(),
            version: 1,
            info: Some(pb::SectionInfo {
                purpose: "orders".to_owned(),
                legal_basis: "contract".to_owned(),
                retention: "10 years".to_owned(),
                recipients: "none".to_owned(),
            }),
            export_policy: Some(pb::ExportPolicy {
                policy: Some(pb::export_policy::Policy::Exported(pb::Exported {})),
            }),
            erase_policy: Some(pb::ErasePolicy {
                policy: Some(pb::erase_policy::Policy::Explicit(pb::Explicit {})),
            }),
            erasable: true,
            ..pb::SectionRegistration::default()
        }),
    }
}

fn control() -> TaskClass {
    TaskClass::new("control").expect("class")
}

/// Creates an export and plays the engine's root plan: one section plan for `orders`, with the
/// job's part key.
async fn planned_export(f: &Fixture) -> JobId {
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
    let engine = WorkerProfile {
        classes: vec![control()],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 10,
        lease: Duration::from_secs(30),
    };
    let plan = f
        .store
        .claim(&WorkerId::new("engine").expect("id"), &engine, now)
        .await
        .expect("claim")
        .expect("the plan task");
    let (_, wrapped) = PartKey::generate(f.keys.as_ref(), job).expect("part key");
    let done = Completion {
        next: vec![NewTask {
            id: TaskId::new(),
            phase: TaskPhase::SectionPlan,
            class: TaskClass::new("svc.orders").expect("class"),
            section: Some("orders".to_owned()),
            partition: None,
            seq: 0,
            level: 0,
        }],
        part_key: Some(wrapped),
        ..Completion::default()
    };
    f.store
        .complete(plan.id, plan.lease, done, now)
        .await
        .expect("plan completes");
    job
}

async fn claim(f: &Fixture, max: u32) -> Vec<pb::Task> {
    f.api
        .claim(call(
            BILLING,
            pb::ClaimRequest {
                classes: vec!["svc.orders".to_owned()],
                max,
                wait: Some(prost_types::Duration {
                    seconds: 0,
                    nanos: 0,
                }),
            },
        ))
        .await
        .expect("claim")
        .into_inner()
        .tasks
}

fn rows(task: &pb::Task, seq: u64, rows: &[&str]) -> pb::AppendRowsRequest {
    pb::AppendRowsRequest {
        task_id: task.task_id.clone(),
        lease_token: task.lease_token.clone(),
        seq,
        rows: rows.iter().map(|r| (*r).to_owned()).collect(),
    }
}

fn complete(task: &pb::Task, rows: u64, partitions: Vec<pb::Partition>) -> pb::CompleteRequest {
    pb::CompleteRequest {
        task_id: task.task_id.clone(),
        lease_token: task.lease_token.clone(),
        partitions,
        rows,
    }
}

/// Opens a part with the job's key, which the engine's assemble task carries.
async fn read_part(f: &Fixture, job: JobId, key: &BlobKey) -> String {
    let engine = WorkerProfile {
        classes: vec![control()],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 10,
        lease: Duration::from_secs(30),
    };
    let assemble = f
        .store
        .claim(
            &WorkerId::new("engine").expect("id"),
            &engine,
            OffsetDateTime::now_utc(),
        )
        .await
        .expect("claim")
        .expect("the assemble task");
    let wrapped = assemble.part_key.expect("a part key");
    let job_key = PartKey::unwrap(f.keys.as_ref(), job, &wrapped).expect("unwrap");
    let sealed = f.blobs.get_stream(key).await.expect("part");
    let opened: Vec<u8> = job_key
        .open(key.as_str(), sealed)
        .expect("open")
        .map(|chunk| chunk.expect("chunk").to_vec())
        .concat()
        .await;
    String::from_utf8(opened).expect("utf-8")
}

/// Claims the section plan as the remote worker and reports two partitions.
async fn plan_two_partitions(f: &Fixture) {
    let plan = claim(f, 4).await;
    assert_eq!(plan.len(), 1);
    assert_eq!(plan[0].phase(), pb::Phase::Plan);
    assert_eq!(plan[0].subject_id, "subject-7");
    let partitions = vec![
        pb::Partition {
            bounds: r#"{"from":0}"#.to_owned(),
            cost: 1,
        },
        pb::Partition {
            bounds: r#"{"from":100}"#.to_owned(),
            cost: 1,
        },
    ];
    let settled = f
        .api
        .complete(call(BILLING, complete(&plan[0], 0, partitions)))
        .await
        .expect("plan settles")
        .into_inner();
    assert_eq!(settled.outcome(), pb::SettleOutcome::Applied);
}

/// Completes `task` a second time, as a worker whose first answer was lost would.
async fn a_repeated_complete_writes_nothing(f: &Fixture, task: &pb::Task, key: &BlobKey) {
    let sealed = || async {
        f.blobs
            .get_stream(key)
            .await
            .expect("part")
            .map(|chunk| chunk.expect("chunk").to_vec())
            .concat()
            .await
    };
    let before = sealed().await;
    let again = f
        .api
        .complete(call(BILLING, complete(task, 3, Vec::new())))
        .await
        .expect("a repeated complete answers")
        .into_inner();
    assert_eq!(again.outcome(), pb::SettleOutcome::LeaseLost);
    assert_eq!(
        sealed().await,
        before,
        "a repeated complete leaves the recorded part alone"
    );
}

#[tokio::test]
async fn a_remote_section_plans_and_extracts_into_sealed_parts() {
    let f = fixture();
    let registered = f
        .api
        .register_section(call(BILLING, registration("orders", 1)))
        .await
        .expect("registered")
        .into_inner();
    assert_eq!(registered.task_class, "svc.orders");
    let job = planned_export(&f).await;

    plan_two_partitions(&f).await;

    let mut extracts = claim(&f, 4).await;
    extracts.sort_by_key(|t| t.seq);
    assert_eq!(extracts.len(), 2);
    assert!(extracts.iter().all(|t| t.phase() == pb::Phase::Extract));
    let first = &extracts[0];
    let big = r#"{"id":9007199254740993}"#;
    let append = |r| f.api.append_rows(call(BILLING, r));
    assert_eq!(
        append(rows(first, 0, &[big, "{}"]))
            .await
            .expect("batch 0")
            .into_inner()
            .rows,
        2
    );
    assert_eq!(
        append(rows(first, 0, &[big, "{}"]))
            .await
            .expect("replay")
            .into_inner()
            .rows,
        0,
        "a replayed batch is ignored"
    );
    let gap = append(rows(first, 2, &["{}"])).await.expect_err("a gap");
    assert_eq!(gap.code(), Code::FailedPrecondition);
    let bad = append(rows(first, 1, &["[1]"]))
        .await
        .expect_err("not an object");
    assert_eq!(bad.code(), Code::InvalidArgument);
    append(rows(first, 1, &[r#"{"b":2}"#]))
        .await
        .expect("batch 1");
    let short = f
        .api
        .complete(call(BILLING, complete(first, 2, Vec::new())))
        .await
        .expect_err("a lost batch");
    assert_eq!(short.code(), Code::InvalidArgument);
    for (task, count) in [(first, 3), (&extracts[1], 0)] {
        let done = f
            .api
            .complete(call(BILLING, complete(task, count, Vec::new())))
            .await
            .expect("extract settles")
            .into_inner();
        assert_eq!(done.outcome(), pb::SettleOutcome::Applied);
    }

    let parts = f.store.parts(job).await.expect("parts");
    assert_eq!(parts.len(), 2);
    assert_eq!((parts[0].record.rows, parts[1].record.rows), (3, 0));
    let key = BlobKey::new(parts[0].record.blob_key.clone()).expect("key");
    assert_eq!(
        read_part(&f, job, &key).await,
        format!("{big}\n{{}}\n{{\"b\":2}}\n"),
        "rows are kept as sent, ids exact"
    );
    // part-00000.<lease>.<attempt>.ndjson -> part-00000.<lease>.chunk-000000.ndjson
    let claim_prefix = key
        .as_str()
        .trim_end_matches(".ndjson")
        .rsplit_once('.')
        .expect("an attempt segment")
        .0;
    let chunk = format!("{claim_prefix}.chunk-000000.ndjson");
    let left = f
        .blobs
        .head(&BlobKey::new(chunk).expect("key"))
        .await
        .expect("head");
    assert_eq!(left, None, "chunks are removed once the settle is written");

    a_repeated_complete_writes_nothing(&f, first, &key).await;
    assert_ne!(
        f.store
            .job(job)
            .await
            .expect("job")
            .expect("present")
            .status,
        JobStatus::Failed
    );
}

#[tokio::test]
async fn callers_stay_inside_their_scope() {
    let f = fixture();
    let anonymous = f
        .api
        .register_section(Request::new(registration("orders", 1)))
        .await
        .expect_err("no token");
    assert_eq!(anonymous.code(), Code::Unauthenticated);
    let mut wrong_audience = Request::new(registration("orders", 1));
    let value = format!("Bearer {}", token(BILLING, "api"));
    wrong_audience
        .metadata_mut()
        .insert("authorization", value.parse().expect("metadata"));
    let refused = f
        .api
        .register_section(wrong_audience)
        .await
        .expect_err("another audience");
    assert_eq!(refused.code(), Code::Unauthenticated);
    let stranger = f
        .api
        .register_section(call("system:serviceaccount:x:y", registration("orders", 1)))
        .await
        .expect_err("no scope");
    assert_eq!(stranger.code(), Code::PermissionDenied);
    let foreign = f
        .api
        .register_section(call(CRM, registration("orders", 1)))
        .await
        .expect_err("another's section");
    assert_eq!(foreign.code(), Code::PermissionDenied);
    let newer = f
        .api
        .register_section(call(BILLING, registration("orders", 2)))
        .await
        .expect_err("another major version");
    assert_eq!(newer.code(), Code::FailedPrecondition);

    let unregistered = f
        .api
        .claim(call(
            BILLING,
            pb::ClaimRequest {
                classes: vec!["svc.orders".to_owned()],
                max: 1,
                wait: None,
            },
        ))
        .await
        .expect_err("not registered");
    assert_eq!(unregistered.code(), Code::FailedPrecondition);
    f.api
        .register_section(call(BILLING, registration("orders", 1)))
        .await
        .expect("registered");
    let other_class = f
        .api
        .claim(call(
            CRM,
            pb::ClaimRequest {
                classes: vec!["svc.orders".to_owned()],
                max: 1,
                wait: None,
            },
        ))
        .await
        .expect_err("another's class");
    assert_eq!(other_class.code(), Code::PermissionDenied);

    planned_export(&f).await;
    let plan = claim(&f, 1).await;
    let stolen = f
        .api
        .heartbeat(call(
            CRM,
            pb::HeartbeatRequest {
                task_id: plan[0].task_id.clone(),
                lease_token: plan[0].lease_token.clone(),
            },
        ))
        .await
        .expect_err("a token sealed for another");
    assert_eq!(stolen.code(), Code::InvalidArgument);
    let beat = f
        .api
        .heartbeat(call(
            BILLING,
            pb::HeartbeatRequest {
                task_id: plan[0].task_id.clone(),
                lease_token: plan[0].lease_token.clone(),
            },
        ))
        .await
        .expect("heartbeat")
        .into_inner();
    assert_eq!(beat.outcome(), pb::HeartbeatOutcome::Extended);
}

#[tokio::test]
async fn a_failure_message_loses_the_subject() {
    let f = fixture();
    f.api
        .register_section(call(BILLING, registration("orders", 1)))
        .await
        .expect("registered");
    let job = planned_export(&f).await;
    let plan = claim(&f, 1).await;
    let far = f
        .api
        .fail(call(
            BILLING,
            pb::FailRequest {
                task_id: plan[0].task_id.clone(),
                lease_token: plan[0].lease_token.clone(),
                kind: pb::FailureKind::NotReady.into(),
                retry_after: Some(prost_types::Duration {
                    seconds: 315_576_000_000,
                    nanos: 0,
                }),
                message: String::new(),
            },
        ))
        .await
        .expect_err("a deadline past the calendar");
    assert_eq!(far.code(), Code::InvalidArgument);
    let failed = f
        .api
        .fail(call(
            BILLING,
            pb::FailRequest {
                task_id: plan[0].task_id.clone(),
                lease_token: plan[0].lease_token.clone(),
                kind: pb::FailureKind::Permanent.into(),
                retry_after: None,
                message: "no account for subject-7".to_owned(),
            },
        ))
        .await
        .expect("fail")
        .into_inner();
    assert_eq!(failed.outcome(), pb::SettleOutcome::Applied);
    let record = f.store.job(job).await.expect("job").expect("present");
    assert_eq!(record.status, JobStatus::Failed);
    let error = record.error.expect("an error");
    assert!(!error.contains("subject-7"), "{error}");
    assert!(error.contains("<redacted>"), "{error}");
}

#[tokio::test]
async fn restrictions_stream_a_snapshot_then_changes() {
    let f = fixture();
    let new = NewRestriction {
        subject: SubjectRef::new("subject-7").expect("subject"),
        purpose: Purpose::new("marketing").expect("purpose"),
        basis: RestrictionBasis::Objection,
        external_ref: None,
    };
    let mut tx = RestrictionStore::begin(f.store.as_ref())
        .await
        .expect("begin");
    f.store
        .restrict(tx.as_mut(), &new, OffsetDateTime::now_utc())
        .await
        .expect("restrict");
    RestrictionStore::commit(f.store.as_ref(), tx)
        .await
        .expect("commit");
    let mut stream = f
        .api
        .watch_restrictions(call(BILLING, pb::WatchRestrictionsRequest { after: None }))
        .await
        .expect("watch")
        .into_inner();
    let first = stream.next().await.expect("a message").expect("ok");
    let restriction = first.restriction.expect("a restriction");
    assert_eq!(
        (
            restriction.subject_id.as_str(),
            restriction.purpose.as_str()
        ),
        ("subject-7", "marketing")
    );
    assert_eq!(restriction.basis(), pb::RestrictionBasis::Objection);
    let synced = stream.next().await.expect("a message").expect("ok");
    assert!(synced.synced && synced.restriction.is_none());
    assert_eq!(synced.cursor, first.cursor);
}

#[tokio::test]
async fn a_lease_token_settles_only_its_own_task() {
    let f = fixture();
    f.api
        .register_section(call(BILLING, registration("orders", 1)))
        .await
        .expect("registered");
    planned_export(&f).await;
    plan_two_partitions(&f).await;
    let extracts = claim(&f, 4).await;
    assert_eq!(extracts.len(), 2);
    let mixed = pb::CompleteRequest {
        task_id: extracts[1].task_id.clone(),
        ..complete(&extracts[0], 0, Vec::new())
    };
    let err = f
        .api
        .complete(call(BILLING, mixed))
        .await
        .expect_err("another task's token");
    assert_eq!(err.code(), Code::InvalidArgument);
    let mixed_rows = pb::AppendRowsRequest {
        task_id: extracts[1].task_id.clone(),
        ..rows(&extracts[0], 0, &["{}"])
    };
    let err = f
        .api
        .append_rows(call(BILLING, mixed_rows))
        .await
        .expect_err("another task's token");
    assert_eq!(err.code(), Code::InvalidArgument);
}

#[tokio::test]
async fn a_snapshot_leaves_out_lifted_restrictions_and_its_cursor_resumes() {
    let f = fixture();
    let watch = |after: Option<String>| {
        f.api
            .watch_restrictions(call(BILLING, pb::WatchRestrictionsRequest { after }))
    };
    let mut empty = watch(None).await.expect("watch").into_inner();
    let synced = empty.next().await.expect("a message").expect("ok");
    assert!(synced.synced && synced.restriction.is_none());
    assert_eq!(synced.cursor, "");
    watch(Some(synced.cursor))
        .await
        .expect("the empty snapshot's cursor resumes");

    let new = NewRestriction {
        subject: SubjectRef::new("subject-7").expect("subject"),
        purpose: Purpose::new("marketing").expect("purpose"),
        basis: RestrictionBasis::Objection,
        external_ref: None,
    };
    let now = OffsetDateTime::now_utc();
    let mut tx = RestrictionStore::begin(f.store.as_ref())
        .await
        .expect("begin");
    let id = f
        .store
        .restrict(tx.as_mut(), &new, now)
        .await
        .expect("restrict");
    f.store
        .lift(tx.as_mut(), id, "objection withdrawn", now)
        .await
        .expect("lift")
        .expect("lifted");
    RestrictionStore::commit(f.store.as_ref(), tx)
        .await
        .expect("commit");
    let mut stream = watch(None).await.expect("watch").into_inner();
    let first = stream.next().await.expect("a message").expect("ok");
    assert!(
        first.synced && first.restriction.is_none(),
        "a lifted restriction is not in the snapshot"
    );
    assert_ne!(first.cursor, "", "the cursor moved past the lift");
}
