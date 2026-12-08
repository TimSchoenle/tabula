//! The router against the in-memory store and blob store.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::Body;
use bytes::Bytes;
use http::request::Parts;
use http::{Request, StatusCode, header};
use http_body_util::BodyExt as _;
use secrecy::SecretString;
use tabula_archive::{AesKeyRing, ArchiveConfig, Delivery, DeliveryChannel};
use tabula_axum::{Authenticate, Caller, RequestApi, RequestPolicy, Stores, Unauthenticated};
use tabula_core::{
    ArtifactId, BlobKey, BlobStore, BlobStores, Clock, Completion, DeliveryFormat, JobId, JobKind,
    JobStore, NewArtifact, NewJob, Settle, StoreId, SubjectIdentifiers, SubjectRef, TaskClass,
    TaskPhase, TicketHasher, TicketScheme, WorkerId, WorkerProfile, WrappedKey,
};
use tabula_testkit::memory::{MemoryBlobStore, MemoryStore};
use time::OffsetDateTime;
use tower::ServiceExt as _;

/// Authenticates `x-subject: <id>` as that subject of the default tenant.
struct HeaderAuth;

#[async_trait]
impl Authenticate for HeaderAuth {
    async fn caller(&self, parts: &Parts) -> Result<Caller, Unauthenticated> {
        let id = parts
            .headers
            .get("x-subject")
            .and_then(|v| v.to_str().ok())
            .ok_or(Unauthenticated)?;
        Ok(Caller {
            subject: SubjectRef::new(id).map_err(|_| Unauthenticated)?,
            region: None,
        })
    }
}

struct FixedClock;

impl Clock for FixedClock {
    fn now(&self) -> OffsetDateTime {
        t0()
    }
}

fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("time")
}

fn class() -> TaskClass {
    TaskClass::new("control").expect("class")
}

struct Setup {
    store: Arc<MemoryStore>,
    blobs: Arc<MemoryBlobStore>,
    router: Router,
}

fn setup() -> Setup {
    let store = Arc::new(MemoryStore::default());
    let blobs = Arc::new(MemoryBlobStore::new());
    let stores = BlobStores::single(blobs.clone());
    let key = SecretString::from("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=");
    let keys = Arc::new(AesKeyRing::from_base64("test", [("test", &key)]).expect("ring"));
    let config = ArchiveConfig::new("export", 1 << 20, 1 << 10).expect("config");
    let delivery = Delivery::new(DeliveryChannel::HostStream, &config, &stores).expect("delivery");
    let api = RequestApi::new(
        Stores {
            jobs: store.clone(),
            tickets: store.clone(),
            blobs: Arc::new(stores),
            keys,
        },
        TicketHasher::new(TicketScheme::Sha256, None),
        delivery,
        Arc::new(HeaderAuth),
        Arc::new(FixedClock),
        RequestPolicy::new(class()),
    )
    .expect("api");
    Setup {
        store,
        blobs,
        router: api.router(),
    }
}

async fn call(
    router: &Router,
    method: &str,
    uri: &str,
    subject: Option<&str>,
) -> (StatusCode, http::HeaderMap, Bytes) {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(subject) = subject {
        request = request.header("x-subject", subject);
    }
    let response = router
        .clone()
        .oneshot(request.body(Body::empty()).expect("request"))
        .await
        .expect("response");
    let status = response.status();
    let headers = response.headers().clone();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("body")
        .to_bytes();
    (status, headers, body)
}

fn json(body: &[u8]) -> serde_json::Value {
    serde_json::from_slice(body).expect("json")
}

#[tokio::test]
async fn an_export_is_requested_once_and_followed_by_its_subject_only() {
    let s = setup();
    let (status, headers, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    let created = json(&body);
    assert_eq!(created["created"], true);
    assert_eq!(created["request"]["kind"], "export");
    assert_eq!(created["request"]["status"], "queued");
    assert_eq!(created["request"]["deadline"], "2027-02-15T08:00:00Z");
    let id = created["request"]["id"].as_str().expect("id").to_owned();

    let (status, _, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
    assert_eq!(status, StatusCode::OK, "the export in progress is returned");
    assert_eq!(json(&body)["request"]["id"], id.as_str());

    let path = format!("/requests/{id}");
    let (status, _, body) = call(&s.router, "GET", &path, Some("s1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["volumes"], serde_json::json!([]));
    for (subject, uri) in [(Some("s2"), path.as_str()), (Some("s1"), "/requests/nope")] {
        let (status, headers, body) = call(&s.router, "GET", uri, subject).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{uri}");
        assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
        assert_eq!(json(&body)["type"], "urn:tabula:problem:not-found");
    }
    let (status, _, _) = call(&s.router, "GET", &path, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
    let (status, _, _) = call(&s.router, "POST", "/exports", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    let (status, _, _) = call(&s.router, "DELETE", &path, Some("s2")).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "another subject cannot cancel it"
    );
    let (status, _, _) = call(&s.router, "DELETE", &path, Some("s1")).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (_, _, body) = call(&s.router, "GET", &path, Some("s1")).await;
    assert_eq!(json(&body)["status"], "cancelled");
}

#[tokio::test]
async fn an_erasure_is_followed_but_not_cancelled() {
    let s = setup();
    let job = NewJob {
        id: JobId::new(),
        kind: JobKind::Erase,
        subject: Some(SubjectRef::new("s1").expect("subject")),
        identifiers: SubjectIdentifiers::new(),
        region: None,
        external_ref: "host".to_owned(),
        priority: 0,
        deadline: None,
        as_of: t0(),
        options: serde_json::json!({}),
        max_attempts: 3,
        singleton_class: class(),
    };
    let id = job.id;
    s.store.create_job(job, t0()).await.expect("create");
    let path = format!("/requests/{id}");
    let (status, _, body) = call(&s.router, "GET", &path, Some("s1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(json(&body)["kind"], "erase");
    let (status, _, body) = call(&s.router, "DELETE", &path, Some("s1")).await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(json(&body)["type"], "urn:tabula:problem:not-cancellable");
}

/// Runs the export through planning (no sections) and assembly, recording one AES ZIP volume
/// whose blob holds `content`.
async fn finish_export(s: &Setup, job: JobId, content: &'static [u8]) {
    let worker = WorkerId::new("test").expect("worker");
    let profile = WorkerProfile {
        classes: vec![class()],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 10,
        lease: Duration::from_secs(10),
    };
    let claim = || async {
        s.store
            .claim(&worker, &profile, t0())
            .await
            .expect("claim")
            .expect("a task")
    };
    let plan = claim().await;
    assert_eq!(plan.phase, TaskPhase::Plan);
    let settled = s
        .store
        .complete(plan.id, plan.lease, Completion::default(), t0())
        .await
        .expect("complete");
    assert_eq!(settled, Settle::Applied);
    let assemble = claim().await;
    assert_eq!(assemble.phase, TaskPhase::Assemble);
    let blob_key = format!("jobs/{job}/archive/l/volume-001.zip");
    let key = BlobKey::new(blob_key.clone()).expect("key");
    let body = Box::pin(futures::stream::iter([Ok(Bytes::from_static(content))]));
    s.blobs.put_stream(&key, body).await.expect("put");
    let artifact = NewArtifact {
        id: ArtifactId::new(),
        volume: 1,
        store: StoreId::default_store(),
        blob_key,
        format: DeliveryFormat::AesZip,
        wrapped_key: WrappedKey {
            key_id: "test".to_owned(),
            bytes: vec![1; 40],
        },
        sha256: "0".repeat(64),
        bytes: content.len() as u64,
        expires_at: t0() + Duration::from_secs(3600),
        max_downloads: 1,
    };
    let done = Completion {
        artifacts: vec![artifact],
        ..Completion::default()
    };
    let settled = s
        .store
        .complete(assemble.id, assemble.lease, done, t0())
        .await
        .expect("complete");
    assert_eq!(settled, Settle::Applied);
}

#[tokio::test]
async fn a_ticket_downloads_a_volume_once() {
    let s = setup();
    let (_, _, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
    let id = json(&body)["request"]["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let job = JobId::from_uuid(id.parse().expect("uuid"));
    finish_export(&s, job, b"PK-not-really-a-zip").await;

    let (status, _, body) = call(&s.router, "GET", &format!("/requests/{id}"), Some("s1")).await;
    assert_eq!(status, StatusCode::OK);
    let request = json(&body);
    assert_eq!(request["status"], "succeeded");
    assert_eq!(
        request["volumes"],
        serde_json::json!([{ "volume": 1, "format": "aes_zip" }])
    );

    let tickets = format!("/requests/{id}/volumes/1/tickets");
    let (status, _, _) = call(&s.router, "POST", &tickets, Some("s2")).await;
    assert_eq!(
        status,
        StatusCode::NOT_FOUND,
        "only the subject mints tickets"
    );
    let (status, _, _) = call(
        &s.router,
        "POST",
        &format!("/requests/{id}/volumes/2/tickets"),
        Some("s1"),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, headers, body) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    let ticket = json(&body);
    assert_eq!(ticket["expires_at"], "2027-01-15T08:05:00Z");
    let download = format!("/{}", ticket["download"].as_str().expect("download"));

    let (status, headers, _) = call(&s.router, "HEAD", &download, None).await;
    assert_eq!(
        status,
        StatusCode::METHOD_NOT_ALLOWED,
        "HEAD would spend the ticket"
    );
    assert_eq!(headers[header::ALLOW], "GET");
    let (status, headers, body) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"PK-not-really-a-zip");
    assert_eq!(headers[header::CONTENT_TYPE], "application/zip");
    assert_eq!(headers[header::CONTENT_LENGTH], "19");
    assert_eq!(headers[header::REFERRER_POLICY], "no-referrer");
    assert!(
        headers[header::CONTENT_DISPOSITION]
            .to_str()
            .expect("text")
            .starts_with("attachment; filename=\"export-"),
    );

    let (status, _, _) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "a ticket is spent once");
    let (status, _, body) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::GONE, "the only download is used");
    assert_eq!(json(&body)["type"], "urn:tabula:problem:gone");
    let (status, _, _) = call(&s.router, "GET", "/downloads/garbage", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_path_that_does_not_decode_is_a_problem() {
    let s = setup();
    for (method, uri) in [
        ("GET", "/requests/%FF"),
        ("DELETE", "/requests/%FF"),
        ("POST", "/requests/%FF/volumes/1/tickets"),
        ("GET", "/downloads/%FF"),
    ] {
        let (status, headers, body) = call(&s.router, method, uri, Some("s1")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{method} {uri}");
        assert_eq!(headers[header::CACHE_CONTROL], "no-store");
        assert_eq!(headers[header::CONTENT_TYPE], "application/problem+json");
        assert_eq!(json(&body)["status"], 404);
    }
}

#[test]
fn a_ticket_view_keeps_the_ticket_out_of_debug() {
    let view = tabula_axum::TicketView {
        ticket: "secret-ticket".to_owned(),
        download: "downloads/secret-ticket".to_owned(),
        expires_at: t0(),
    };
    assert!(!format!("{view:?}").contains("secret-ticket"));
}

#[tokio::test]
async fn the_openapi_document_describes_every_route() {
    let s = setup();
    let (status, _, body) = call(&s.router, "GET", "/openapi.json", None).await;
    assert_eq!(status, StatusCode::OK);
    let doc = json(&body);
    assert!(
        doc["openapi"].as_str().expect("version").starts_with("3.1"),
        "{}",
        doc["openapi"]
    );
    let paths = doc["paths"].as_object().expect("paths");
    let mut operations: Vec<String> = paths
        .iter()
        .flat_map(|(path, item)| {
            item.as_object()
                .expect("path item")
                .keys()
                .map(move |method| format!("{method} {path}"))
        })
        .collect();
    operations.sort();
    assert_eq!(
        operations,
        [
            "delete /requests/{job}",
            "get /downloads/{ticket}",
            "get /openapi.json",
            "get /requests/{job}",
            "post /exports",
            "post /requests/{job}/volumes/{volume}/tickets",
        ]
    );
    assert_eq!(
        doc,
        serde_json::to_value(RequestApi::openapi()).expect("json")
    );
}
