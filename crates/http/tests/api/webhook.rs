//! The webhook dispatcher against the in-memory store and a scripted transport.

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU16, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use tabula_core::{
    Clock, EndpointId, EventKind, EventOutbox, JobId, JobKind, JobStore, NewJob, NewRestriction,
    Purpose, RestrictionBasis, RestrictionStore, SubjectIdentifiers, SubjectRef, TaskClass,
    TenantId,
};
use tabula_http::mock::{MockTransport, status};
use tabula_http::{
    DispatchReport, WebhookDispatcher, WebhookEndpoint, WebhookPolicy, WebhookSecret,
};
use tabula_testkit::memory::MemoryStore;
use time::OffsetDateTime;

const SECRET: &str = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw";

struct TestClock(Mutex<OffsetDateTime>);

impl TestClock {
    fn at(&self, at: OffsetDateTime) {
        *self.0.lock().expect("clock") = at;
    }
}

impl Clock for TestClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().expect("clock")
    }
}

fn t0() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_800_000_000).expect("time")
}

fn job(kind: JobKind, tenant: &str) -> NewJob {
    let tenant = TenantId::new(tenant).expect("tenant");
    NewJob {
        id: JobId::new(),
        kind,
        subject: Some(SubjectRef::in_tenant(tenant, "s1").expect("subject")),
        identifiers: SubjectIdentifiers::new(),
        region: None,
        external_ref: "ticket-7".to_owned(),
        priority: 0,
        deadline: None,
        as_of: t0(),
        options: serde_json::json!({}),
        max_attempts: 3,
        singleton_class: TaskClass::new("control").expect("class"),
    }
}

fn endpoint(id: &str, events: &[EventKind], tenant: Option<&str>) -> WebhookEndpoint {
    WebhookEndpoint {
        id: EndpointId::new(id).expect("id"),
        url: format!("https://hooks.example/{id}").parse().expect("url"),
        secret: WebhookSecret::parse(SECRET).expect("secret"),
        events: events.iter().copied().collect::<BTreeSet<_>>(),
        tenant: tenant.map(|t| TenantId::new(t).expect("tenant")),
    }
}

struct Setup {
    store: Arc<MemoryStore>,
    clock: Arc<TestClock>,
    transport: MockTransport,
    answer: Arc<AtomicU16>,
    dispatcher: WebhookDispatcher,
}

fn setup(endpoints: Vec<WebhookEndpoint>, policy: WebhookPolicy) -> Setup {
    let store = Arc::new(MemoryStore::default());
    let clock = Arc::new(TestClock(Mutex::new(t0())));
    let answer = Arc::new(AtomicU16::new(204));
    let code = Arc::clone(&answer);
    let transport = MockTransport::new(move |_| Ok(status(code.load(Ordering::SeqCst))));
    let dispatcher = WebhookDispatcher::new(
        Arc::clone(&store) as Arc<dyn EventOutbox>,
        Arc::new(transport.clone()),
        Arc::clone(&clock) as Arc<dyn Clock>,
        endpoints,
        policy,
    )
    .expect("dispatcher");
    Setup {
        store,
        clock,
        transport,
        answer,
        dispatcher,
    }
}

fn body(request: &http::Request<Bytes>) -> serde_json::Value {
    serde_json::from_slice(request.body()).expect("json body")
}

fn header<'a>(request: &'a http::Request<Bytes>, name: &str) -> &'a str {
    request
        .headers()
        .get(name)
        .expect("header")
        .to_str()
        .expect("text")
}

#[tokio::test]
async fn an_event_is_posted_signed_to_the_endpoints_that_want_it() {
    let s = setup(
        vec![
            endpoint("all", &[], None),
            endpoint("ready-only", &[EventKind::JobReady], None),
            endpoint("other-tenant", &[], Some("acme")),
        ],
        WebhookPolicy::default(),
    );
    // Every endpoint starts from now.
    s.dispatcher.dispatch().await.expect("first pass");
    let created = job(JobKind::Export, "default");
    let id = created.id;
    s.store.create_job(created, t0()).await.expect("create");

    let report = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(report.delivered, 1);
    let requests = s.transport.requests();
    assert_eq!(requests.len(), 1, "only the endpoint that wants it");
    let request = &requests[0];
    assert_eq!(request.method(), http::Method::POST);
    assert_eq!(request.uri(), "https://hooks.example/all");
    let json = body(request);
    assert_eq!(json["type"], "job.created");
    assert_eq!(json["data"]["job_id"], id.to_string());
    assert_eq!(json["data"]["tenant"], "default");
    assert_eq!(json["data"]["detail"]["kind"], "export");
    assert!(
        !request.body().windows(8).any(|w| w == b"ticket-7"),
        "the host's reference is not sent"
    );
    assert!(
        !request.body().windows(2).any(|w| w == b"s1"),
        "the subject is not sent"
    );

    let id_header = header(request, "webhook-id");
    let timestamp = header(request, "webhook-timestamp");
    assert_eq!(timestamp, t0().unix_timestamp().to_string());
    let expected = WebhookSecret::parse(SECRET).expect("secret").sign(
        id_header,
        t0().unix_timestamp(),
        request.body(),
    );
    assert_eq!(header(request, "webhook-signature"), expected);

    assert_eq!(
        s.dispatcher.dispatch().await.expect("pass"),
        DispatchReport::default(),
        "nothing is sent twice"
    );
}

#[tokio::test]
async fn a_restriction_change_is_posted_without_its_subject() {
    let s = setup(
        vec![endpoint(
            "restrictions",
            &[EventKind::RestrictionChanged],
            None,
        )],
        WebhookPolicy::default(),
    );
    s.dispatcher.dispatch().await.expect("first pass");
    let restrictions: &dyn RestrictionStore = &*s.store;
    let mut tx = restrictions.begin().await.expect("begin");
    let id = restrictions
        .restrict(
            tx.as_mut(),
            &NewRestriction {
                subject: SubjectRef::new("subject-42").expect("subject"),
                purpose: Purpose::new("ads.targeting").expect("purpose"),
                basis: RestrictionBasis::Objection,
                external_ref: None,
            },
            t0(),
        )
        .await
        .expect("restrict");
    restrictions.commit(tx).await.expect("commit");

    let report = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(report.delivered, 1);
    let requests = s.transport.requests();
    let json = body(&requests[0]);
    assert_eq!(json["type"], "restriction.changed");
    assert_eq!(json["data"]["job_id"], serde_json::Value::Null);
    assert_eq!(json["data"]["detail"]["restriction"], id.to_string());
    assert_eq!(json["data"]["detail"]["purpose"], "ads.targeting");
    assert!(
        !requests[0].body().windows(10).any(|w| w == b"subject-42"),
        "the subject is not sent"
    );
}

/// Pins the signature to the Standard Webhooks reference vector, so any receiver library
/// checks it.
#[test]
fn signatures_match_the_standard_webhooks_reference() {
    let secret = WebhookSecret::parse(SECRET).expect("secret");
    let signature = secret.sign(
        "msg_p5jXN8AQM9LWM0D4loKWxJek",
        1_614_265_330,
        br#"{"test": 2432232314}"#,
    );
    assert_eq!(signature, "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=");
    assert!(WebhookSecret::parse("whsec_c2hvcnQ=").is_err(), "too short");
    assert!(WebhookSecret::parse("whsec_!!").is_err(), "not base64");
    assert_eq!(format!("{secret:?}"), "WebhookSecret(..)");
}

#[tokio::test]
async fn a_failed_delivery_is_retried_with_backoff_and_then_given_up() {
    let policy = WebhookPolicy {
        max_attempts: 3,
        retry_base: Duration::from_secs(10),
        ..WebhookPolicy::default()
    };
    let s = setup(vec![endpoint("crm", &[], None)], policy);
    s.dispatcher.dispatch().await.expect("first pass");
    s.store
        .create_job(job(JobKind::Erase, "default"), t0())
        .await
        .expect("create");
    s.answer.store(503, Ordering::SeqCst);
    let first = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!((first.delivered, first.deferred), (0, 1));

    s.clock.at(t0() + Duration::from_secs(9));
    let early = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(
        early,
        DispatchReport::default(),
        "not due before its backoff"
    );

    s.clock.at(t0() + Duration::from_secs(10));
    let second = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(second.deferred, 1, "attempt 2 fails and waits 20s");
    s.clock.at(t0() + Duration::from_secs(29));
    assert_eq!(
        s.dispatcher.dispatch().await.expect("pass"),
        DispatchReport::default()
    );
    s.clock.at(t0() + Duration::from_secs(30));
    let third = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(third.given_up, 1, "the last attempt gives up");
    s.clock.at(t0() + Duration::from_hours(24));
    assert_eq!(
        s.dispatcher.dispatch().await.expect("pass"),
        DispatchReport::default()
    );
    assert_eq!(s.transport.requests().len(), 3);
    let ids: BTreeSet<String> = s
        .transport
        .requests()
        .iter()
        .map(|r| header(r, "webhook-id").to_owned())
        .collect();
    assert_eq!(ids.len(), 1, "a retry keeps the event's id");
}

#[tokio::test]
async fn a_failing_event_does_not_hold_back_later_ones() {
    let s = setup(vec![endpoint("crm", &[], None)], WebhookPolicy::default());
    s.dispatcher.dispatch().await.expect("first pass");
    s.store
        .create_job(job(JobKind::Export, "default"), t0())
        .await
        .expect("create");
    s.answer.store(500, Ordering::SeqCst);
    s.dispatcher.dispatch().await.expect("pass");
    s.answer.store(200, Ordering::SeqCst);
    s.store
        .create_job(job(JobKind::Export, "default"), t0())
        .await
        .expect("create");
    let report = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(report.delivered, 1, "the later event goes out at once");
    s.clock.at(t0() + Duration::from_secs(30));
    let retried = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(retried.delivered, 1, "the failed one follows on its retry");
}

#[tokio::test]
async fn a_retry_the_endpoint_no_longer_wants_is_dropped() {
    let s = setup(vec![endpoint("crm", &[], None)], WebhookPolicy::default());
    s.dispatcher.dispatch().await.expect("first pass");
    s.store
        .create_job(job(JobKind::Export, "default"), t0())
        .await
        .expect("create");
    s.answer.store(503, Ordering::SeqCst);
    let failed = s.dispatcher.dispatch().await.expect("pass");
    assert_eq!(failed.deferred, 1);

    // The same endpoint, now serving another tenant only.
    s.answer.store(204, Ordering::SeqCst);
    let narrowed = WebhookDispatcher::new(
        Arc::clone(&s.store) as Arc<dyn EventOutbox>,
        Arc::new(s.transport.clone()),
        Arc::clone(&s.clock) as Arc<dyn Clock>,
        vec![endpoint("crm", &[], Some("acme"))],
        WebhookPolicy::default(),
    )
    .expect("dispatcher");
    s.clock.at(t0() + Duration::from_hours(1));
    assert_eq!(
        narrowed.dispatch().await.expect("pass"),
        DispatchReport::default(),
        "the other tenant's event is not sent"
    );
    s.clock.at(t0() + Duration::from_hours(24));
    assert_eq!(
        s.dispatcher.dispatch().await.expect("pass"),
        DispatchReport::default(),
        "and its retry is gone"
    );
    assert_eq!(s.transport.requests().len(), 1);
}

/// Holds requests to `/slow` for a minute and notes when other requests arrive.
struct SlowOne {
    inner: MockTransport,
    started: tokio::time::Instant,
    others_at: Mutex<Vec<Duration>>,
}

#[async_trait::async_trait]
impl tabula_http::Transport for SlowOne {
    async fn send(
        &self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<tabula_http::BodyStream>, tabula_http::TransportError> {
        if request.uri().path() == "/slow" {
            tokio::time::sleep(Duration::from_secs(60)).await;
        } else {
            self.others_at
                .lock()
                .expect("times")
                .push(self.started.elapsed());
        }
        self.inner.send(request).await
    }
}

#[tokio::test(start_paused = true)]
async fn a_slow_endpoint_does_not_hold_up_the_others() {
    let store = Arc::new(MemoryStore::default());
    let clock = Arc::new(TestClock(Mutex::new(t0())));
    let transport = Arc::new(SlowOne {
        inner: MockTransport::new(|_| Ok(status(204))),
        started: tokio::time::Instant::now(),
        others_at: Mutex::new(Vec::new()),
    });
    let dispatcher = WebhookDispatcher::new(
        Arc::clone(&store) as Arc<dyn EventOutbox>,
        Arc::clone(&transport) as Arc<dyn tabula_http::Transport>,
        Arc::clone(&clock) as Arc<dyn Clock>,
        vec![endpoint("slow", &[], None), endpoint("fast", &[], None)],
        WebhookPolicy::default(),
    )
    .expect("dispatcher");
    dispatcher.dispatch().await.expect("first pass");
    store
        .create_job(job(JobKind::Export, "default"), t0())
        .await
        .expect("create");
    let report = dispatcher.dispatch().await.expect("pass");
    assert_eq!(
        (report.delivered, report.deferred),
        (1, 1),
        "slow times out"
    );
    assert_eq!(
        *transport.others_at.lock().expect("times"),
        vec![Duration::ZERO],
        "fast is served while slow waits"
    );
}

#[test]
fn debug_output_leaves_out_the_url_path_and_query() {
    let mut hook = endpoint("crm", &[], None);
    hook.url = "https://hooks.example:8443/in/abc?token=private-value"
        .parse()
        .expect("url");
    let shown = format!("{hook:?}");
    assert!(shown.contains("https://hooks.example:8443/…"), "{shown}");
    assert!(!shown.contains("private-value"), "{shown}");
    assert!(!shown.contains("/in/abc"), "{shown}");
}

#[tokio::test]
async fn endpoints_are_checked() {
    let store = Arc::new(MemoryStore::default());
    let clock = Arc::new(TestClock(Mutex::new(t0())));
    let build = |endpoints, policy| {
        WebhookDispatcher::new(
            Arc::clone(&store) as Arc<dyn EventOutbox>,
            Arc::new(MockTransport::new(|_| Ok(status(200)))),
            Arc::clone(&clock) as Arc<dyn Clock>,
            endpoints,
            policy,
        )
    };
    let twice = build(
        vec![endpoint("a", &[], None), endpoint("a", &[], None)],
        WebhookPolicy::default(),
    );
    assert!(twice.is_err());
    let mut with_password = endpoint("b", &[], None);
    with_password.url = "https://user:pw@hooks.example/".parse().expect("url");
    assert!(build(vec![with_password], WebhookPolicy::default()).is_err());
    let no_attempts = WebhookPolicy {
        max_attempts: 0,
        ..WebhookPolicy::default()
    };
    assert!(build(Vec::new(), no_attempts).is_err());
    let no_concurrency = WebhookPolicy {
        concurrency: 0,
        ..WebhookPolicy::default()
    };
    assert!(build(Vec::new(), no_concurrency).is_err());
}
