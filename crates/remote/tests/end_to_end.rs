//! A remote worker against a real task API over gRPC, with the server's engine planning and
//! assembling: exports, erasures and the restriction watch, end to end.

use std::net::SocketAddr;
use std::num::NonZeroU32;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use base64::Engine as _;
use jsonwebtoken::{EncodingKey, Header};
use secrecy::{SecretSlice, SecretString};
use tabula_archive::{AesKeyRing, ArchiveConfig, Terms};
use tabula_core::{
    BlobStores, Clock, EraseContext, ErasePolicy, ExportPolicy, ExtractContext, JobId, JobKind,
    JobStatus, JobStore, NewJob, NewRestriction, Partition, PlanContext, Purpose, RestrictionBasis,
    RestrictionStore, RowSink, Section, SectionCatalog, SectionEraser, SectionError, SectionInfo,
    SubjectIdentifiers, SubjectRef, TaskClass, WorkerProfile,
};
use tabula_proto::task::v1::task_service_server::TaskServiceServer;
use tabula_remote::{
    RemoteError, RemoteSection, RemoteWorker, RemoteWorkerConfig, Restrictions, RestrictionsError,
    StaticToken, TaskClient,
};
use tabula_runtime::RuntimeConfig;
use tabula_server::{
    Engine, EngineConfig, EngineParts, GrantKey, JwtAuthenticator, JwtPolicy, Principal, Scope,
    Scopes, StaticJwks, TaskApi, TaskApiConfig, TaskApiParts,
};
use tabula_testkit::memory::{MemoryBlobStore, MemoryStore};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

const ISSUER: &str = "https://kubernetes.default.svc";
const KEY_PEM: &str = "-----BEGIN PRIVATE KEY-----
MIGHAgEAMBMGByqGSM49AgEGCCqGSM49AwEHBG0wawIBAQQgrAJ+gvF3IDMqMkCS
7elalZB7N4wOB8qIY6EaIVLx4SChRANCAATAyNgvNoorhwg1QyWp/gii7buMg9mc
u9swYD+TUZPovsyQ55ZRlwcZOfQRzXe9p0qTWY+hs7NApfmVomI6kvAF
-----END PRIVATE KEY-----
";
const BILLING: &str = "system:serviceaccount:billing:worker";

struct Wall;

impl Clock for Wall {
    fn now(&self) -> OffsetDateTime {
        OffsetDateTime::now_utc()
    }
}

fn token(sub: &str) -> SecretString {
    let mut header = Header::new(jsonwebtoken::Algorithm::ES256);
    header.kid = Some("k1".to_owned());
    let exp = OffsetDateTime::now_utc().unix_timestamp() + 600;
    let claims = serde_json::json!({ "iss": ISSUER, "aud": "tabula", "sub": sub, "exp": exp });
    let key = EncodingKey::from_ec_pem(KEY_PEM.as_bytes()).expect("a signing key");
    SecretString::from(jsonwebtoken::encode(&header, &claims, &key).expect("signed"))
}

fn class(name: &str) -> TaskClass {
    TaskClass::new(name).expect("class")
}

/// The orders of one subject, kept in memory so the eraser can remove them.
#[derive(Default)]
struct Orders {
    rows: Mutex<Vec<(String, u32)>>,
}

impl Orders {
    fn with(subject: &str, count: u32) -> Arc<Self> {
        let orders = Self::default();
        orders
            .rows
            .lock()
            .expect("rows")
            .extend((0..count).map(|n| (subject.to_owned(), n)));
        Arc::new(orders)
    }

    fn of(&self, subject: &str) -> Vec<u32> {
        let rows = self.rows.lock().expect("rows");
        rows.iter()
            .filter(|(s, _)| s == subject)
            .map(|(_, n)| *n)
            .collect()
    }
}

#[async_trait]
impl Section for Orders {
    fn name(&self) -> &'static str {
        "orders"
    }

    fn describe(&self) -> SectionInfo {
        SectionInfo::new("orders", "contract", "10 years", "none")
    }

    fn export_policy(&self) -> ExportPolicy {
        ExportPolicy::Exported
    }

    fn erase_policy(&self) -> ErasePolicy {
        ErasePolicy::Explicit
    }

    async fn plan(&self, _cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        // Even and odd order numbers: two partitions.
        Ok((0..2)
            .map(|half| Partition {
                bounds: serde_json::json!({ "half": half }),
                cost: 1,
            })
            .collect())
    }

    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        let half = cx.partition.bounds["half"].as_u64().unwrap_or(0);
        for n in self.of(cx.subject.id()) {
            if u64::from(n) % 2 == half {
                sink.push(serde_json::json!({ "order": n })).await?;
            }
        }
        Ok(())
    }
}

#[async_trait]
impl SectionEraser for Orders {
    fn name(&self) -> &'static str {
        "orders"
    }

    async fn erase(&self, cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        // Two rows per batch, so the worker has to call again.
        let mut rows = self.rows.lock().expect("rows");
        let mut removed = 0;
        rows.retain(|(s, _)| {
            if removed < 2 && s == cx.subject.id() {
                removed += 1;
                false
            } else {
                true
            }
        });
        Ok(removed)
    }

    async fn verify_erased(&self, cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        Ok(self.of(cx.subject.id()).is_empty())
    }
}

struct Server {
    store: Arc<MemoryStore>,
    addr: SocketAddr,
    shutdown: CancellationToken,
}

impl Drop for Server {
    fn drop(&mut self) {
        self.shutdown.cancel();
    }
}

fn key_ring() -> Arc<AesKeyRing> {
    let key: Vec<u8> = (0..32).collect();
    let key = SecretString::from(base64::engine::general_purpose::STANDARD.encode(key));
    Arc::new(AesKeyRing::from_base64("test", [("test", &key)]).expect("ring"))
}

/// The task API on a local port, with the engine running over the same memory stores.
async fn server() -> Server {
    let store = Arc::new(MemoryStore::default());
    let blobs = BlobStores::single(Arc::new(MemoryBlobStore::new()));
    let keys = key_ring();
    let jwks = serde_json::from_value(serde_json::json!({ "keys": [{
        "kty": "EC", "crv": "P-256", "kid": "k1", "alg": "ES256", "use": "sig",
        "x": "wMjYLzaKK4cINUMlqf4Iou27jIPZnLvbMGA_k1GT6L4",
        "y": "zJDnllGXBxk59BHNd72nSpNZj6Gzs0Cl-ZWiYjqS8AU",
    }]}))
    .expect("a key set");
    let mut config = TaskApiConfig::default();
    config.max_wait = Duration::from_millis(200);
    config.restriction_poll = Duration::from_millis(50);
    let api = TaskApi::new(
        TaskApiParts {
            jobs: store.clone(),
            catalog: store.clone(),
            restrictions: store.clone(),
            blobs: blobs.clone(),
            keys: keys.clone(),
            auth: Arc::new(JwtAuthenticator::new(
                JwtPolicy::new(ISSUER, "tabula"),
                Arc::new(StaticJwks(jwks)),
            )),
            scopes: Scopes::new([(Principal::new(BILLING), Scope::new(["orders"]))]),
            grants: GrantKey::new(&SecretSlice::from(vec![9u8; 32])).expect("key"),
            clock: Arc::new(Wall),
        },
        config,
    )
    .expect("api");
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("a port");
    let addr = listener.local_addr().expect("address");
    let shutdown = CancellationToken::new();
    let stop = shutdown.clone();
    tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(TaskServiceServer::new(api))
            .serve_with_incoming_shutdown(
                tokio_stream::wrappers::TcpListenerStream::new(listener),
                stop.cancelled(),
            )
            .await
            .expect("the server runs");
    });

    let profile = WorkerProfile {
        classes: vec![class("control"), class("light"), class("heavy")],
        concurrency: NonZeroU32::new(4).expect("nonzero"),
        max_task_cost: 100,
        lease: Duration::from_secs(30),
    };
    let runtime = RuntimeConfig {
        poll_max: Duration::from_millis(100),
        ..RuntimeConfig::new(class("light"), class("heavy"), 50)
    };
    let mut engine = EngineConfig::new(
        profile,
        runtime,
        ArchiveConfig::new("export", 64 << 20, 1 << 20).expect("archive"),
        Terms {
            ttl: Duration::from_hours(24),
            max_downloads: 3,
        },
    );
    engine.refresh = Duration::from_millis(50);
    let engine = Engine::new(
        EngineParts {
            jobs: store.clone(),
            catalog: store.clone(),
            blobs,
            keys,
            clock: Arc::new(Wall),
            ledger: None,
            resolver: None,
            holds: None,
        },
        engine,
    )
    .expect("engine");
    tokio::spawn(engine.run(shutdown.clone()));
    Server {
        store,
        addr,
        shutdown,
    }
}

async fn client(server: &Server, sub: &str) -> TaskClient {
    let channel = tonic::transport::Endpoint::from_shared(format!("http://{}", server.addr))
        .expect("endpoint")
        .connect()
        .await
        .expect("connected");
    TaskClient::new(channel, Arc::new(StaticToken(token(sub))))
}

fn config() -> RemoteWorkerConfig {
    let mut config = RemoteWorkerConfig::default();
    config.wait = Duration::from_millis(200);
    // Small batches, so an extract sends more than one.
    config.batch_rows = 2;
    config
}

async fn job(store: &MemoryStore, kind: JobKind, subject: &str) -> JobId {
    let id = JobId::new();
    let now = OffsetDateTime::now_utc();
    store
        .create_job(
            NewJob {
                id,
                kind,
                subject: Some(SubjectRef::new(subject).expect("subject")),
                identifiers: SubjectIdentifiers::new(),
                region: None,
                external_ref: "r".to_owned(),
                priority: 0,
                deadline: None,
                as_of: now,
                options: serde_json::json!({}),
                max_attempts: 3,
                singleton_class: class("control"),
            },
            now,
        )
        .await
        .expect("job");
    id
}

/// Waits until `section` is in the catalog and the engine has had time to pick it up: a job
/// planned before that would not include it.
async fn registered(store: &MemoryStore, section: &str) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !SectionCatalog::sections(store)
        .await
        .expect("catalog")
        .iter()
        .any(|e| e.spec.name == section)
    {
        assert!(tokio::time::Instant::now() < deadline, "never registered");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    // Several engine refreshes.
    tokio::time::sleep(Duration::from_millis(300)).await;
}

async fn finished(store: &MemoryStore, job: JobId) -> JobStatus {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let record = store.job(job).await.expect("job").expect("present");
        if record.status.is_terminal() {
            assert_eq!(record.error, None, "{:?}", record.status);
            return record.status;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the job never ended"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_remote_section_is_exported_and_erased() {
    let server = server().await;
    let orders = Orders::with("subject-7", 5);
    let worker = RemoteWorker::new(
        client(&server, BILLING).await,
        [RemoteSection::new(orders.clone(), 1).with_eraser(orders.clone())],
        config(),
    )
    .expect("worker");
    let stop = CancellationToken::new();
    let running = tokio::spawn(worker.run(stop.clone()));
    registered(&server.store, "orders").await;

    let export = job(&server.store, JobKind::Export, "subject-7").await;
    assert_eq!(finished(&server.store, export).await, JobStatus::Succeeded);
    let parts = server.store.parts(export).await.expect("parts");
    let mut rows: Vec<u64> = parts.iter().map(|p| p.record.rows).collect();
    rows.sort_unstable();
    // Orders 0, 2, 4 and 1, 3.
    assert_eq!(rows, [2, 3]);

    let erase = job(&server.store, JobKind::Erase, "subject-7").await;
    assert_eq!(finished(&server.store, erase).await, JobStatus::Succeeded);
    assert_eq!(orders.of("subject-7"), Vec::<u32>::new());

    stop.cancel();
    running
        .await
        .expect("joined")
        .expect("the worker stops cleanly");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_section_outside_the_scope_is_refused() {
    let server = server().await;
    let orders = Orders::with("subject-7", 1);
    let worker = RemoteWorker::new(
        client(&server, "system:serviceaccount:crm:worker").await,
        [RemoteSection::new(orders, 1)],
        config(),
    )
    .expect("worker");
    let err = worker
        .run(CancellationToken::new())
        .await
        .expect_err("refused");
    assert!(
        matches!(&err, RemoteError::Refused { section, .. } if section == "orders"),
        "{err}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restrictions_reach_the_local_copy() {
    let server = server().await;
    let stop = CancellationToken::new();
    let subject = SubjectRef::new("subject-7").expect("subject");
    let purpose = Purpose::new("marketing").expect("purpose");
    let restrictions = Restrictions::watch(
        client(&server, BILLING).await,
        Duration::from_secs(60),
        stop.clone(),
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let wait_for = |want: bool| {
        let restrictions = restrictions.clone();
        let (subject, purpose) = (subject.clone(), purpose.clone());
        async move {
            loop {
                match restrictions.is_restricted(&subject, &purpose) {
                    Ok(got) if got == want => return,
                    Ok(_) | Err(RestrictionsError::NotSynced) => {}
                    Err(other) => panic!("{other}"),
                }
                assert!(
                    tokio::time::Instant::now() < deadline,
                    "never became {want}"
                );
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    };
    wait_for(false).await;

    let now = OffsetDateTime::now_utc();
    let mut tx = RestrictionStore::begin(server.store.as_ref())
        .await
        .expect("tx");
    let id = server
        .store
        .restrict(
            tx.as_mut(),
            &NewRestriction {
                subject: subject.clone(),
                purpose: purpose.clone(),
                basis: RestrictionBasis::Objection,
                external_ref: None,
            },
            now,
        )
        .await
        .expect("restricted");
    RestrictionStore::commit(server.store.as_ref(), tx)
        .await
        .expect("committed");
    wait_for(true).await;

    let mut tx = RestrictionStore::begin(server.store.as_ref())
        .await
        .expect("tx");
    server
        .store
        .lift(tx.as_mut(), id, "withdrawn", OffsetDateTime::now_utc())
        .await
        .expect("lifted");
    RestrictionStore::commit(server.store.as_ref(), tx)
        .await
        .expect("committed");
    wait_for(false).await;
    stop.cancel();
}
