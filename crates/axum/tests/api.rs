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
use std::sync::Mutex;
use tabula_archive::{AesKeyRing, ArchiveConfig, Delivery, DeliveryChannel};

use tabula_axum::{
    Audit, Authenticate, Authorize, Caller, Denied, InvalidPolicy, Operation, RequestApi,
    RequestEvent, RequestPolicy, Stores, Unauthenticated,
};
use tabula_core::{
    ArtifactId, BlobKey, BlobStore, BlobStores, Clock, Completion, DeliveryFormat, FailureKind,
    JobId, JobKind, JobStore, NewArtifact, NewJob, Settle, StoreId, SubjectRef, TaskClass,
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
        Ok(Caller::new(
            SubjectRef::new(id).map_err(|_| Unauthenticated)?,
        ))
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
    setup_with(|api| api)
}

fn setup_with(extend: impl FnOnce(RequestApi) -> RequestApi) -> Setup {
    setup_using(RequestPolicy::new(class()), extend)
}

fn setup_using(policy: RequestPolicy, extend: impl FnOnce(RequestApi) -> RequestApi) -> Setup {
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
        policy,
    )
    .expect("api");
    Setup {
        store,
        blobs,
        router: extend(api).router(),
    }
}

async fn call(
    router: &Router,
    method: &str,
    uri: &str,
    subject: Option<&str>,
) -> (StatusCode, http::HeaderMap, Bytes) {
    call_with(router, method, uri, subject, &[]).await
}

async fn call_with(
    router: &Router,
    method: &str,
    uri: &str,
    subject: Option<&str>,
    extra: &[(header::HeaderName, &str)],
) -> (StatusCode, http::HeaderMap, Bytes) {
    let mut request = Request::builder().method(method).uri(uri);
    if let Some(subject) = subject {
        request = request.header("x-subject", subject);
    }
    for (name, value) in extra {
        request = request.header(name, *value);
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
    let job = NewJob::new(
        JobKind::Erase,
        Some(SubjectRef::new("s1").expect("subject")),
        "host".to_owned(),
        t0(),
        class(),
    );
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
    let profile = WorkerProfile::new(vec![class()], NonZeroU32::MIN, 10, Duration::from_secs(10));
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
        serde_json::json!([{
            "volume": 1,
            "format": "aes_zip",
            "bytes": 19,
            "sha256": "0".repeat(64),
            "expires_at": "2027-01-15T09:00:00Z",
            "downloads_left": 1,
        }])
    );
    assert!(request.get("error").is_none());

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
    assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
    assert_eq!(headers["content-digest"], ZERO_DIGEST);
    assert_eq!(headers["repr-digest"], ZERO_DIGEST);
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
            "get /requests",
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

#[tokio::test]
async fn the_caller_lists_its_own_requests_newest_first() {
    let s = setup();
    let (_, _, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
    let export = json(&body)["request"]["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let erase = NewJob::new(
        JobKind::Erase,
        Some(SubjectRef::new("s1").expect("subject")),
        "host".to_owned(),
        t0(),
        class(),
    );
    let erase_id = erase.id;
    s.store
        .create_job(erase, t0() + Duration::from_secs(60))
        .await
        .expect("create");
    call(&s.router, "POST", "/exports", Some("s2")).await;

    let (status, headers, body) = call(&s.router, "GET", "/requests", Some("s1")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    let listed = json(&body);
    let requests = listed["requests"].as_array().expect("requests");
    let ids: Vec<_> = requests
        .iter()
        .map(|r| r["id"].as_str().expect("id"))
        .collect();
    assert_eq!(ids, [erase_id.to_string().as_str(), export.as_str()]);
    assert_eq!(requests[1]["kind"], "export");
    assert_eq!(requests[1]["created_at"], "2027-01-15T08:00:00Z");
    assert_eq!(requests[1]["finished_at"], serde_json::Value::Null);
    assert_eq!(requests[1]["volumes"], serde_json::json!([]));

    let (_, _, body) = call(&s.router, "GET", "/requests?limit=1", Some("s1")).await;
    assert_eq!(
        json(&body)["requests"].as_array().expect("requests").len(),
        1
    );
    for uri in [
        "/requests?limit=0",
        "/requests?limit=101",
        "/requests?limit=x",
    ] {
        let (status, _, body) = call(&s.router, "GET", uri, Some("s1")).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{uri}");
        assert_eq!(json(&body)["type"], "urn:tabula:problem:bad-request");
    }
    let (status, _, _) = call(&s.router, "GET", "/requests", None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

/// Refuses ticket minting and cancelling with the host's own answer, and records every
/// operation it was asked about.
#[derive(Default)]
struct StepUpPolicy {
    asked: Mutex<Vec<Operation>>,
}

#[async_trait]
impl Authorize for StepUpPolicy {
    async fn authorize(
        &self,
        caller: &Caller,
        operation: Operation,
        _: &Parts,
    ) -> Result<(), Denied> {
        assert_eq!(caller.subject.id(), "s1");
        self.asked.lock().expect("lock").push(operation);
        match operation {
            Operation::MintTicket { .. } | Operation::CancelRequest(_) => Err(Denied::new((
                StatusCode::FORBIDDEN,
                [(header::CONTENT_TYPE, "application/problem+json")],
                r#"{"type":"step_up_required"}"#,
            ))),
            _ => Ok(()),
        }
    }
}

#[tokio::test]
async fn the_hosts_authorization_refuses_with_its_own_answer() {
    let policy = Arc::new(StepUpPolicy::default());
    let s = setup_with(|api| api.with_authorize(policy.clone()));
    let (status, _, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
    assert_eq!(status, StatusCode::CREATED);
    let id = json(&body)["request"]["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let job = JobId::from_uuid(id.parse().expect("uuid"));
    // While queued, so a cancel that slipped past the refusal would show.
    let (status, _, _) = call(&s.router, "DELETE", &format!("/requests/{id}"), Some("s1")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    let (_, _, body) = call(&s.router, "GET", &format!("/requests/{id}"), Some("s1")).await;
    assert_eq!(
        json(&body)["status"],
        "queued",
        "the refused cancel changed nothing"
    );
    finish_export(&s, job, b"PK").await;

    let (status, _, _) = call(&s.router, "GET", "/requests", Some("s1")).await;
    assert_eq!(status, StatusCode::OK);
    let tickets = format!("/requests/{id}/volumes/1/tickets");
    let (status, headers, body) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(json(&body)["type"], "step_up_required");
    let (status, _, _) = call(&s.router, "POST", &tickets, None).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "authentication comes first"
    );

    assert_eq!(
        *policy.asked.lock().expect("lock"),
        [
            Operation::RequestExport,
            Operation::CancelRequest(job),
            Operation::ReadRequest(job),
            Operation::ListRequests,
            Operation::MintTicket { job, volume: 1 },
        ]
    );
}

/// Pins the order: an anonymous request is answered `401` before its query or path is read, so
/// a malformed one learns nothing and a host's refusal is never skipped for a well-formed one.
#[tokio::test]
async fn authentication_comes_before_any_validation() {
    let s = setup();
    for (method, uri) in [
        ("GET", "/requests?limit=0"),
        ("GET", "/requests?limit=x"),
        ("GET", "/requests/not-a-uuid"),
        ("DELETE", "/requests/not-a-uuid"),
        ("POST", "/requests/not-a-uuid/volumes/1/tickets"),
        (
            "POST",
            "/requests/00000000-0000-0000-0000-000000000000/volumes/x/tickets",
        ),
    ] {
        let (status, _, _) = call(&s.router, method, uri, None).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED, "{method} {uri}");
    }
}

/// Pins the redaction: a host's refusal may set a cookie, and `Denied`'s `Debug` must not print it.
#[test]
fn a_refusal_debugs_without_its_headers() {
    let denied = Denied::new((
        StatusCode::FORBIDDEN,
        [(header::SET_COOKIE, "session=secret-token")],
        "refused",
    ));
    let shown = format!("{denied:?}");
    assert!(shown.contains("403"), "{shown}");
    assert!(!shown.contains("secret-token"), "{shown}");
}

#[derive(Default)]
struct Recorder {
    events: Mutex<Vec<RequestEvent>>,
}

#[async_trait]
impl Audit for Recorder {
    async fn record(&self, event: RequestEvent, _: &Parts) {
        self.events.lock().expect("lock").push(event);
    }
}

#[tokio::test]
async fn every_change_is_reported_to_the_hosts_audit() {
    let audit = Arc::new(Recorder::default());
    let s = setup_with(|api| api.with_audit(audit.clone()));
    let subject = SubjectRef::new("s1").expect("subject");
    let (_, _, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
    let id = json(&body)["request"]["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let job = JobId::from_uuid(id.parse().expect("uuid"));
    call(&s.router, "POST", "/exports", Some("s1")).await;
    finish_export(&s, job, b"PK").await;
    call(&s.router, "GET", &format!("/requests/{id}"), Some("s1")).await;
    let (_, _, body) = call(
        &s.router,
        "POST",
        &format!("/requests/{id}/volumes/1/tickets"),
        Some("s1"),
    )
    .await;
    let download = format!("/{}", json(&body)["download"].as_str().expect("download"));
    let (status, _, _) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::OK);
    call(&s.router, "GET", &download, None).await;
    call(&s.router, "DELETE", &format!("/requests/{id}"), Some("s1")).await;

    assert_eq!(
        *audit.events.lock().expect("lock"),
        [
            RequestEvent::ExportRequested {
                subject: subject.clone(),
                job,
                created: true,
            },
            RequestEvent::ExportRequested {
                subject: subject.clone(),
                job,
                created: false,
            },
            RequestEvent::TicketMinted {
                subject: subject.clone(),
                job,
                volume: 1,
                expires_at: t0() + Duration::from_secs(300),
            },
            RequestEvent::Downloaded {
                subject: subject.clone(),
                job,
                volume: 1,
            },
            RequestEvent::ExportCancelled {
                subject: subject.clone(),
                job,
            },
            RequestEvent::VolumesPurged {
                subject,
                job,
                volumes: 1,
            },
        ],
        "reads, a spent ticket and failures are not reported"
    );
}

/// The RFC 9530 field for the sha256 `finish_export` records: 32 zero bytes.
const ZERO_DIGEST: &str = "sha-256=:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=:";

/// Requests an export for `s1`, finishes it with `content`, and returns the export's id and the
/// path its tickets are minted at.
async fn finished(s: &Setup, content: &'static [u8]) -> (JobId, String) {
    let (_, _, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
    let id = json(&body)["request"]["id"]
        .as_str()
        .expect("id")
        .to_owned();
    let job = JobId::from_uuid(id.parse().expect("uuid"));
    finish_export(s, job, content).await;
    (job, format!("/requests/{id}/volumes/1/tickets"))
}

/// A fresh ticket's download path.
async fn ticket(s: &Setup, tickets: &str) -> String {
    let (status, _, body) = call(&s.router, "POST", tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::CREATED);
    format!("/{}", json(&body)["download"].as_str().expect("download"))
}

#[tokio::test]
async fn a_range_resumes_a_download_with_206() {
    let s = setup();
    let (_, tickets) = finished(&s, b"PK-not-really-a-zip").await;
    let download = ticket(&s, &tickets).await;
    let (status, headers, body) = call_with(
        &s.router,
        "GET",
        &download,
        None,
        &[(header::RANGE, "bytes=3-6")],
    )
    .await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(&body[..], b"not-");
    assert_eq!(headers[header::CONTENT_LENGTH], "4");
    assert_eq!(headers[header::CONTENT_RANGE], "bytes 3-6/19");
    assert_eq!(headers[header::ACCEPT_RANGES], "bytes");
    assert_eq!(headers["repr-digest"], ZERO_DIGEST);
    assert!(
        headers.get("content-digest").is_none(),
        "a range is not the whole volume"
    );
    let (status, _, _) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::GONE, "the range counted the download");
}

#[tokio::test]
async fn several_ranges_get_the_whole_volume() {
    let s = setup();
    let (_, tickets) = finished(&s, b"PK-not-really-a-zip").await;
    let download = ticket(&s, &tickets).await;
    let (status, headers, body) = call_with(
        &s.router,
        "GET",
        &download,
        None,
        &[(header::RANGE, "bytes=0-1,5-9")],
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"PK-not-really-a-zip");
    assert!(headers.get(header::CONTENT_RANGE).is_none());
}

/// Pins the refund: a range past the end delivers nothing, so it must not use up the volume's
/// only download.
#[tokio::test]
async fn a_range_past_the_end_answers_416_and_costs_no_download() {
    let s = setup();
    let (_, tickets) = finished(&s, b"PK-not-really-a-zip").await;
    let download = ticket(&s, &tickets).await;
    let (status, headers, body) = call_with(
        &s.router,
        "GET",
        &download,
        None,
        &[(header::RANGE, "bytes=19-")],
    )
    .await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(headers[header::CONTENT_RANGE], "bytes */19");
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(
        json(&body)["type"],
        "urn:tabula:problem:range-not-satisfiable"
    );
    let (status, _, _) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "the ticket is spent");
    let download = ticket(&s, &tickets).await;
    let (status, _, body) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"PK-not-really-a-zip");
}

/// Refuses every download, and records what it was asked about.
#[derive(Default)]
struct SuspendedPolicy {
    asked: Mutex<Vec<Operation>>,
}

#[async_trait]
impl Authorize for SuspendedPolicy {
    async fn authorize(
        &self,
        caller: &Caller,
        operation: Operation,
        _: &Parts,
    ) -> Result<(), Denied> {
        assert_eq!(caller.subject.id(), "s1");
        self.asked.lock().expect("lock").push(operation);
        match operation {
            Operation::Download { .. } => Err(Denied::new((
                StatusCode::FORBIDDEN,
                [(header::CONTENT_TYPE, "application/problem+json")],
                r#"{"type":"account_suspended"}"#,
            ))),
            _ => Ok(()),
        }
    }

    fn asks_about_downloads(&self) -> bool {
        true
    }
}

/// Pins the download-time check: a ticket minted before the account was suspended used to stay
/// spendable, because the download asked the host nothing. The refusal also gives the download
/// back, and an unknown ticket is refused before the host is asked.
#[tokio::test]
async fn the_host_can_refuse_a_ticket_at_download_time() {
    let policy = Arc::new(SuspendedPolicy::default());
    let s = setup_with(|api| api.with_authorize(policy.clone()));
    let (job, tickets) = finished(&s, b"PK").await;
    let (status, _, _) = call(&s.router, "GET", "/downloads/garbage", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    policy.asked.lock().expect("lock").clear();

    let download = ticket(&s, &tickets).await;
    let (status, headers, body) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    assert_eq!(json(&body)["type"], "account_suspended");
    let (status, _, _) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "the refused download was given back"
    );
    assert_eq!(
        *policy.asked.lock().expect("lock"),
        [
            Operation::MintTicket { job, volume: 1 },
            Operation::Download { job, volume: 1 },
            Operation::MintTicket { job, volume: 1 },
        ]
    );
}

/// Pins the early purge: cancelling an export that already ended used to change nothing, so a
/// subject could not withdraw an archive before it expired.
#[tokio::test]
async fn cancelling_an_ended_export_purges_its_volumes() {
    let s = setup();
    let (job, tickets) = finished(&s, b"PK-not-really-a-zip").await;
    let download = ticket(&s, &tickets).await;
    let request = format!("/requests/{}", job.as_uuid());
    let (status, headers, _) = call(&s.router, "DELETE", &request, Some("s1")).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    let (_, _, body) = call(&s.router, "GET", &request, Some("s1")).await;
    let view = json(&body);
    assert_eq!(view["status"], "succeeded");
    assert_eq!(view["volumes"], serde_json::json!([]));
    let (status, _, _) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::NOT_FOUND, "the purge spent the ticket");
    let (status, _, _) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::GONE);
}

/// Fails `job`'s plan task permanently with `message`.
async fn fail_export(s: &Setup, message: &str) {
    let worker = WorkerId::new("test").expect("worker");
    let profile = WorkerProfile::new(vec![class()], NonZeroU32::MIN, 10, Duration::from_secs(10));
    let plan = s
        .store
        .claim(&worker, &profile, t0())
        .await
        .expect("claim")
        .expect("a task");
    let settled = s
        .store
        .fail(
            plan.id,
            plan.lease,
            FailureKind::Permanent,
            message,
            None,
            t0(),
        )
        .await
        .expect("fail");
    assert_eq!(settled, Settle::Applied);
}

#[tokio::test]
async fn a_failure_reason_is_shown_only_when_the_policy_says_so() {
    for expose in [false, true] {
        let mut policy = RequestPolicy::new(class());
        policy.expose_failure_reason = expose;
        let s = setup_using(policy, |api| api);
        let (_, _, body) = call(&s.router, "POST", "/exports", Some("s1")).await;
        let id = json(&body)["request"]["id"]
            .as_str()
            .expect("id")
            .to_owned();
        fail_export(&s, "section reading: timed out").await;
        let (_, _, body) = call(&s.router, "GET", &format!("/requests/{id}"), Some("s1")).await;
        let view = json(&body);
        assert_eq!(view["status"], "failed");
        if expose {
            assert_eq!(view["error"], "section reading: timed out");
        } else {
            assert!(view.get("error").is_none(), "the reason leaked: {view}");
        }
    }
}

/// Refuses every operation it does not know, as a policy written for 1.1 may.
struct OldPolicy;

#[async_trait]
impl Authorize for OldPolicy {
    async fn authorize(&self, _: &Caller, operation: Operation, _: &Parts) -> Result<(), Denied> {
        match operation {
            Operation::RequestExport | Operation::MintTicket { .. } => Ok(()),
            _ => Err(Denied::new(StatusCode::FORBIDDEN)),
        }
    }
}

/// Pins the 1.1 contract: downloads were not asked about, so a policy that refuses what it does
/// not know must not start refusing every download after a minor upgrade.
#[tokio::test]
async fn a_policy_that_does_not_ask_about_downloads_is_not_asked() {
    let s = setup_with(|api| api.with_authorize(Arc::new(OldPolicy)));
    let (_, tickets) = finished(&s, b"PK").await;
    let download = ticket(&s, &tickets).await;
    let (status, _, body) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(&body[..], b"PK");
}

/// Never answers about a download, and says when it was asked.
#[derive(Default)]
struct StuckPolicy {
    asked: tokio::sync::Notify,
}

#[async_trait]
impl Authorize for StuckPolicy {
    async fn authorize(&self, _: &Caller, operation: Operation, _: &Parts) -> Result<(), Denied> {
        if matches!(operation, Operation::Download { .. }) {
            self.asked.notify_one();
            std::future::pending::<()>().await;
        }
        Ok(())
    }

    fn asks_about_downloads(&self) -> bool {
        true
    }
}

/// Pins the bound on the host's check: a download waiting on a host that never answers kept the
/// volume's only download counted, and the sweeper could purge the volume meanwhile.
#[tokio::test]
async fn a_host_that_does_not_answer_in_time_costs_no_download() {
    let mut policy = RequestPolicy::new(class());
    policy.download_check_timeout = Duration::from_millis(20);
    let s = setup_using(policy, |api| {
        api.with_authorize(Arc::new(StuckPolicy::default()))
    });
    let (_, tickets) = finished(&s, b"PK").await;
    let download = ticket(&s, &tickets).await;
    let (status, headers, _) = call(&s.router, "GET", &download, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(headers[header::CACHE_CONTROL], "no-store");
    let (status, _, _) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::CREATED, "the download was given back");
}

/// Pins the refund on cancellation: a client that hung up while the host was asked left the
/// download counted, because the refund only ran on an answer.
#[tokio::test]
async fn a_download_dropped_while_the_host_is_asked_costs_no_download() {
    let policy = Arc::new(StuckPolicy::default());
    let s = setup_with(|api| api.with_authorize(policy.clone()));
    let (_, tickets) = finished(&s, b"PK").await;
    let download = ticket(&s, &tickets).await;
    tokio::select! {
        _ = call(&s.router, "GET", &download, None) => panic!("the host never answers"),
        () = policy.asked.notified() => {}
    }
    for _ in 0..10 {
        tokio::task::yield_now().await;
    }
    let (status, _, _) = call(&s.router, "POST", &tickets, Some("s1")).await;
    assert_eq!(status, StatusCode::CREATED, "the download was given back");
}

#[test]
fn a_download_check_timeout_is_bounded() {
    for timeout in [Duration::ZERO, Duration::from_secs(31)] {
        let mut policy = RequestPolicy::new(class());
        policy.download_check_timeout = timeout;
        let store = Arc::new(MemoryStore::default());
        let stores = BlobStores::single(Arc::new(MemoryBlobStore::new()));
        let key = SecretString::from("AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=");
        let keys = Arc::new(AesKeyRing::from_base64("test", [("test", &key)]).expect("ring"));
        let config = ArchiveConfig::new("export", 1 << 20, 1 << 10).expect("config");
        let delivery =
            Delivery::new(DeliveryChannel::HostStream, &config, &stores).expect("delivery");
        let refused = RequestApi::new(
            Stores {
                jobs: store.clone(),
                tickets: store,
                blobs: Arc::new(stores),
                keys,
            },
            TicketHasher::new(TicketScheme::Sha256, None),
            delivery,
            Arc::new(HeaderAuth),
            Arc::new(FixedClock),
            policy,
        );
        assert_eq!(
            refused.map(|_| ()).unwrap_err(),
            InvalidPolicy::DownloadCheckTimeout(timeout)
        );
    }
}
