//! `tabula-server`: the task API remote workers call, the engine that plans and assembles their
//! jobs, the sweeper, and optionally the request API host backends call.
//!
//! ```text
//! TABULA_CONFIG=/etc/tabula/server.toml TABULA_SECRETS_DIR=/run/secrets tabula-server
//! ```
//!
//! Every replica runs the same process: they share only Postgres and the blob stores. SIGTERM
//! (or Ctrl-C) stops claims, drains the engine's tasks and ends the servers gracefully.

use std::net::SocketAddr;
use std::process::ExitCode;
use std::sync::{Arc, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use tabula_archive::{ArchiveConfig, Delivery, KeyRingSettings, ReloadingKeyRing};
use tabula_axum::{RequestApi, RequestPolicy, Stores};
use tabula_core::{BlobStores, Clock, KeyProvider, PurgeClaim};
use tabula_proto::task::v1::task_service_server::TaskServiceServer;
use tabula_runtime::{PurgeAudit, Sweeper, SystemClock};
use tabula_server::{
    Authenticator, Engine, EngineParts, FallbackAuthenticator, HostAuthenticate, HttpJwks,
    JwtAuthenticator, JwtPolicy, TaskApi, TaskApiParts, TokenReviewAuthenticator,
    TraceContextLayer,
};
use tabula_server_app::{
    AuthSettings, Built, BuiltRequests, Config, LOG_FORMAT_VAR, LOG_LEVEL_VAR, LogFormat,
    TelemetrySettings, loader,
};
use tabula_store_pg::PgJobStore;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing_subscriber::EnvFilter;

/// Largest gRPC message the task API reads. A batch of rows must fit: workers size batches by
/// bytes as well as by count.
const MAX_MESSAGE_BYTES: usize = 16 << 20;

/// How often a mounted key directory is checked for a rotated ring.
const KEY_WATCH: Duration = Duration::from_secs(30);

fn main() -> ExitCode {
    // Loading reads files and the environment and logs nothing, so the subscriber goes up right
    // after it, built from `telemetry`.
    let config: Config = match loader().load() {
        Ok(config) => config,
        Err(error) => {
            install_bootstrap_logs();
            tracing::error!(%error, "cannot load the configuration");
            return ExitCode::FAILURE;
        }
    };
    if let Err(error) = install_logs(&config.telemetry) {
        install_bootstrap_logs();
        tracing::error!(%error, "invalid configuration");
        return ExitCode::FAILURE;
    }
    let built = match config.build() {
        Ok(built) => built,
        Err(error) => {
            tracing::error!(%error, "invalid configuration");
            return ExitCode::FAILURE;
        }
    };
    let runtime = match tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
    {
        Ok(runtime) => runtime,
        Err(error) => {
            tracing::error!(%error, "cannot start the runtime");
            return ExitCode::FAILURE;
        }
    };
    match runtime.block_on(serve(built)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "tabula-server stopped");
            ExitCode::FAILURE
        }
    }
}

/// Installs the subscriber described by `telemetry`.
///
/// # Errors
/// A `log_level` that is not a filter directive; nothing is installed then.
fn install_logs(telemetry: &TelemetrySettings) -> Result<(), String> {
    let filter = EnvFilter::try_new(&telemetry.log_level).map_err(|e| {
        format!(
            "telemetry.log_level is not a filter directive: `{}`: {e}",
            telemetry.log_level
        )
    })?;
    init_logs(filter, telemetry.log_format);
    Ok(())
}

/// Installs the subscriber that reports a configuration that could not be read or used: the
/// defaults, overridden by the variables the loader derives for `telemetry.log_level` and
/// `telemetry.log_format`. An override that does not parse is ignored rather than reported, so
/// the report it would replace is not buried.
fn install_bootstrap_logs() {
    let defaults = TelemetrySettings::default();
    let filter = std::env::var(LOG_LEVEL_VAR)
        .ok()
        .and_then(|level| EnvFilter::try_new(level).ok())
        .unwrap_or_else(|| EnvFilter::new(&defaults.log_level));
    let format = match std::env::var(LOG_FORMAT_VAR) {
        Ok(format) if format.eq_ignore_ascii_case("plain") => LogFormat::Plain,
        Ok(format) if format.eq_ignore_ascii_case("json") => LogFormat::Json,
        _ => defaults.log_format,
    };
    init_logs(filter, format);
}

fn init_logs(filter: EnvFilter, format: LogFormat) {
    let logs = tracing_subscriber::fmt().with_env_filter(filter);
    match format {
        LogFormat::Json => logs.json().init(),
        LogFormat::Plain => logs.init(),
    }
}

async fn serve(built: Built) -> Result<(), String> {
    let store = connect(&built).await?;
    let clock: Arc<dyn Clock> = Arc::new(SystemClock);
    let shutdown = CancellationToken::new();
    // The first server that stops on its own, which makes the process exit with a failure.
    let failure: Arc<OnceLock<String>> = Arc::new(OnceLock::new());
    let mut tasks = JoinSet::new();

    if let Some(addr) = built.metrics_listen {
        serve_metrics(addr, &shutdown, &mut tasks).await?;
    }
    let keys = key_ring(&built.keys, &shutdown, &mut tasks)?;
    let auth = authenticator(&built.auth)?;

    let api = TaskApi::new(
        TaskApiParts {
            jobs: store.clone(),
            catalog: store.clone(),
            restrictions: store.clone(),
            blobs: built.blobs.clone(),
            keys: Arc::clone(&keys),
            auth: Arc::clone(&auth),
            scopes: built.scopes,
            grants: built.grants,
            clock: Arc::clone(&clock),
        },
        built.tasks,
    )
    .map_err(|e| format!("task API: {e}"))?
    // Ends open restriction streams on shutdown: the transport waits for every stream.
    .with_shutdown(shutdown.clone());
    // Built, and bound, before anything serves: a request API that cannot start stops the
    // process before the task API takes work.
    let requests = match built.requests {
        Some(requests) => {
            let parts = RequestParts {
                store: store.clone(),
                blobs: built.blobs.clone(),
                keys: Arc::clone(&keys),
                auth: Arc::clone(&auth),
                clock: Arc::clone(&clock),
            };
            Some(bind_requests(requests, &built.engine.archive, built.sweeper.drain, parts).await?)
        }
        None => None,
    };
    let service = TaskServiceServer::new(api)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    let stop = shutdown.clone();
    let failed = Arc::clone(&failure);
    let addr = built.tasks_listen;
    tasks.spawn(async move {
        tracing::info!(%addr, "tabula serves the task API");
        if let Err(error) = tonic::transport::Server::builder()
            .layer(TraceContextLayer)
            .add_service(service)
            .serve_with_shutdown(addr, stop.cancelled())
            .await
        {
            stopped("task API", &error, &failed, &stop);
        }
    });

    if let Some(bound) = requests {
        spawn_requests(bound, &shutdown, &failure, &mut tasks);
    }

    let engine = Engine::new(
        EngineParts {
            jobs: store.clone(),
            catalog: store.clone(),
            blobs: built.blobs.clone(),
            keys,
            clock: Arc::clone(&clock),
            ledger: built.ledger,
            resolver: None,
            holds: Some(store.clone()),
        },
        built.engine,
    )
    .map_err(|e| format!("engine: {e}"))?;
    tasks.spawn(engine.run(shutdown.clone()));
    let sweeper = Sweeper::new(
        store,
        built.blobs,
        Arc::new(LogPurges),
        clock,
        built.sweeper,
    );
    let stop = shutdown.clone();
    tasks.spawn(async move { sweeper.run(stop).await });

    tokio::select! {
        () = signal() => tracing::info!("tabula-server shuts down"),
        () = shutdown.cancelled() => {}
    }
    shutdown.cancel();
    while tasks.join_next().await.is_some() {}
    failure.get().map_or(Ok(()), |error| Err(error.clone()))
}

/// Serves the request API until `shutdown`.
fn spawn_requests(
    (addr, router, listener): (SocketAddr, axum::Router, tokio::net::TcpListener),
    shutdown: &CancellationToken,
    failure: &Arc<OnceLock<String>>,
    tasks: &mut JoinSet<()>,
) {
    let stop = shutdown.clone();
    let failed = Arc::clone(failure);
    tasks.spawn(async move {
        tracing::info!(%addr, "tabula serves the request API");
        let graceful = stop.clone();
        if let Err(error) = axum::serve(listener, router)
            .with_graceful_shutdown(async move { graceful.cancelled().await })
            .await
        {
            stopped("request API", &error, &failed, &stop);
        }
    });
}

/// A server stopped on its own: logs it, records it as the process's failure and stops the rest.
fn stopped(
    server: &str,
    error: &dyn std::fmt::Display,
    failure: &OnceLock<String>,
    stop: &CancellationToken,
) {
    tracing::error!(server, %error, "a server stopped");
    let _ = failure.set(format!("the {server} stopped: {error}"));
    stop.cancel();
}

/// The job store, migrated first when asked to.
/// Bucket bounds for the `_seconds` histograms: tasks run from milliseconds to an hour.
const SECONDS_BUCKETS: &[f64] = &[
    0.01, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 120.0, 300.0, 600.0, 1800.0,
    3600.0,
];

/// Bucket bounds for volume sizes, 1 MiB to 16 GiB.
const BYTES_BUCKETS: &[f64] = &[
    1_048_576.0,
    4_194_304.0,
    16_777_216.0,
    67_108_864.0,
    268_435_456.0,
    1_073_741_824.0,
    4_294_967_296.0,
    17_179_869_184.0,
];

/// How often the recorder drains histogram samples when nothing scrapes it.
const METRICS_UPKEEP: std::time::Duration = std::time::Duration::from_secs(5);

/// Installs the Prometheus recorder for the `tabula_*` series and serves `GET /metrics`.
async fn serve_metrics(
    addr: std::net::SocketAddr,
    shutdown: &CancellationToken,
    tasks: &mut JoinSet<()>,
) -> Result<(), String> {
    use metrics_exporter_prometheus::{Matcher, PrometheusBuilder};
    let handle = PrometheusBuilder::new()
        .set_buckets_for_metric(Matcher::Suffix("_seconds".to_owned()), SECONDS_BUCKETS)
        .and_then(|b| {
            b.set_buckets_for_metric(
                Matcher::Full(tabula_archive::metrics::ARTIFACT_BYTES.to_owned()),
                BYTES_BUCKETS,
            )
        })
        .and_then(PrometheusBuilder::install_recorder)
        .map_err(|e| format!("metrics: {e}"))?;
    tabula_runtime::metrics::describe();
    tabula_archive::metrics::describe();
    // Drains histogram samples even when nothing scrapes; `render` alone would leave them to
    // pile up while Prometheus is away.
    let upkeep = handle.clone();
    let stop = shutdown.clone();
    tasks.spawn(async move {
        let mut tick = tokio::time::interval(METRICS_UPKEEP);
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = stop.cancelled() => break,
                _ = tick.tick() => upkeep.run_upkeep(),
            }
        }
    });
    let router = axum::Router::new().route(
        "/metrics",
        axum::routing::get(move || std::future::ready(handle.render())),
    );
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("metrics.listen: {e}"))?;
    let stop = shutdown.clone();
    tasks.spawn(async move {
        tracing::info!(%addr, "tabula serves metrics");
        let graceful = stop.clone();
        if let Err(error) = axum::serve(listener, router)
            .with_graceful_shutdown(async move { graceful.cancelled().await })
            .await
        {
            tracing::error!(%error, "the metrics endpoint stopped");
            stop.cancel();
        }
    });
    Ok(())
}

async fn connect(built: &Built) -> Result<Arc<PgJobStore>, String> {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(built.max_connections)
        .connect(secrecy::ExposeSecret::expose_secret(&built.database_url))
        .await
        // sqlx's connect error does not repeat the URL.
        .map_err(|e| format!("cannot connect to Postgres: {e}"))?;
    if built.migrate {
        tabula_store_pg::migrate(&pool)
            .await
            .map_err(|e| format!("cannot migrate: {e}"))?;
    }
    Ok(Arc::new(PgJobStore::new(pool, built.store.clone())))
}

/// The key ring: watched for rotations when read from a directory.
fn key_ring(
    settings: &KeyRingSettings,
    shutdown: &CancellationToken,
    tasks: &mut JoinSet<()>,
) -> Result<Arc<dyn KeyProvider>, String> {
    Ok(match settings.dir().map_err(|e| format!("keys: {e}"))? {
        Some(dir) => {
            let ring = Arc::new(ReloadingKeyRing::open(dir).map_err(|e| format!("keys: {e}"))?);
            let stop = shutdown.clone();
            tasks.spawn(Arc::clone(&ring).watch(KEY_WATCH, async move { stop.cancelled().await }));
            ring
        }
        None => Arc::new(settings.load().map_err(|e| format!("keys: {e}"))?),
    })
}

/// What the request API shares with the rest of the process.
struct RequestParts {
    store: Arc<PgJobStore>,
    blobs: BlobStores,
    keys: Arc<dyn KeyProvider>,
    auth: Arc<dyn Authenticator>,
    clock: Arc<dyn Clock>,
}

/// The request API's address, router and bound listener.
async fn bind_requests(
    requests: BuiltRequests,
    archive: &ArchiveConfig,
    drain: Duration,
    parts: RequestParts,
) -> Result<(SocketAddr, axum::Router, tokio::net::TcpListener), String> {
    let addr = requests.listen;
    let router = request_api(requests, archive, drain, parts)?;
    let listener = tokio::net::TcpListener::bind(addr)
        .await
        .map_err(|e| format!("requests.listen: {e}"))?;
    Ok((addr, router, listener))
}

/// The request API's router, for the hosts `requests` lists.
fn request_api(
    requests: BuiltRequests,
    archive: &ArchiveConfig,
    drain: Duration,
    parts: RequestParts,
) -> Result<axum::Router, String> {
    let delivery = Delivery::new(requests.delivery.channel(), archive, &parts.blobs)
        .map_err(|e| format!("requests.delivery: {e}"))?;
    // A redirect must expire before the sweeper may delete the volume it points at.
    delivery
        .check_drain(drain)
        .map_err(|e| format!("requests.delivery: {e} (raise sweeper.drain)"))?;
    let mut policy = RequestPolicy::new(requests.singleton_class);
    policy.ticket_ttl = requests.ticket_ttl;
    policy.max_attempts = requests.max_attempts;
    let api = RequestApi::new(
        Stores {
            jobs: parts.store.clone(),
            tickets: parts.store,
            blobs: Arc::new(parts.blobs),
            keys: parts.keys,
        },
        requests.hasher,
        delivery,
        Arc::new(HostAuthenticate::new(parts.auth, requests.hosts)),
        parts.clock,
        policy,
    )
    .map_err(|e| format!("requests: {e}"))?;
    Ok(api.router())
}

/// JWTs checked against the issuer's keys, falling back to TokenReview when asked to and the
/// keys cannot be fetched.
fn authenticator(settings: &AuthSettings) -> Result<Arc<dyn Authenticator>, String> {
    let source = HttpJwks::new(
        settings.issuer.clone(),
        settings.jwks_uri.clone(),
        settings.ca_path.as_deref(),
        settings.bearer_token_path.clone(),
        settings.timeout,
    )
    .map_err(|e| format!("auth: {e}"))?;
    let jwt: Arc<dyn Authenticator> = Arc::new(JwtAuthenticator::new(
        JwtPolicy::new(settings.issuer.clone(), settings.audience.clone()),
        Arc::new(source),
    ));
    if !settings.token_review {
        return Ok(jwt);
    }
    let review = TokenReviewAuthenticator::in_cluster(settings.audience.clone(), settings.timeout)
        .map_err(|e| format!("auth.token_review: {e}"))?;
    Ok(Arc::new(FallbackAuthenticator::new(jwt, Arc::new(review))))
}

/// Purges are already in the audit trail (the store's triggers write them); this only logs.
struct LogPurges;

#[async_trait]
impl PurgeAudit for LogPurges {
    async fn purged(&self, purge: &PurgeClaim) {
        tracing::info!(job = %purge.job, volume = purge.volume, "tabula purged a volume");
    }
}

async fn signal() {
    let ctrl_c = async {
        if let Err(error) = tokio::signal::ctrl_c().await {
            tracing::error!(%error, "cannot listen for Ctrl-C");
            std::future::pending::<()>().await;
        }
    };
    #[cfg(unix)]
    let term = async {
        match tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate()) {
            Ok(mut term) => {
                term.recv().await;
            }
            Err(error) => {
                tracing::error!(%error, "cannot listen for SIGTERM");
                std::future::pending::<()>().await;
            }
        }
    };
    #[cfg(not(unix))]
    let term = std::future::pending::<()>();
    tokio::select! {
        () = ctrl_c => {}
        () = term => {}
    }
}
