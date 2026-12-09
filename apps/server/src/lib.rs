//! The `tabula-server` process: its configuration, loaded through terrace-config, and the step
//! that checks it and turns it into what `tabula-server`'s parts take.
//!
//! `main.rs` wires the parts together; everything here is plain data and checks, so the tests
//! can load a configuration without a database.

use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use secrecy::{ExposeSecret as _, SecretBox, SecretSlice, SecretString};
use serde::Deserialize;
use tabula_archive::{
    ArchiveSettings, DeliverySettings, InvalidArchiveConfig, InvalidTerms, KeyRingSettings,
    KeyRingSettingsError, Terms,
};
use tabula_blob::{Access, BlobStoreSettings, OpenBlobStoreError};
use tabula_core::placement::Single;
use tabula_core::{
    BlobStore, BlobStores, GonePolicy, InvalidPlacement, InvalidStores, LedgerKey, Placement,
    PlacementSettings, ProfileError, StoreId, TaskClass, TenantId, TicketHasher, TicketScheme,
    WorkerProfile,
};
use tabula_runtime::{InvalidRuntimeConfig, InvalidSweeperConfig, RuntimeConfig, SweeperConfig};
use tabula_server::{
    EngineConfig, GrantKey, Principal, Scope, Scopes, TaskApiConfig, UploadLimits,
};
use tabula_store_pg::{InvalidPgStoreConfig, PgStoreConfig};
use terrace_config::Terrace;
use terrace_config::schema::Describe;

/// The prefix every layer's names derive from: `TABULA_CONFIG`, `TABULA_AUTH__ISSUER`,
/// `TABULA_SECRETS_DIR`.
pub const PREFIX: &str = "TABULA_";

/// Environment spelling of `telemetry.log_level`, read directly on the one path where there is
/// no configuration to read it from: a configuration that would not load.
pub const LOG_LEVEL_VAR: &str = "TABULA_TELEMETRY__LOG_LEVEL";

/// Environment spelling of `telemetry.log_format`, read directly on the same path.
pub const LOG_FORMAT_VAR: &str = "TABULA_TELEMETRY__LOG_FORMAT";

/// The loader, shared by the server and its schema generator so both spell keys the same way.
#[must_use]
pub fn loader() -> Terrace {
    Terrace::new(PREFIX)
}

/// The server's configuration.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The Postgres URL of the job store. Supply it from the secrets directory or a `_FILE`
    /// variable, never from the TOML file.
    #[config(secret)]
    pub database_url: SecretString,
    /// Connections the server keeps to Postgres.
    #[serde(default = "defaults::max_connections")]
    #[config(range(min = 1))]
    pub max_connections: u32,
    /// Apply tabula's migrations at startup. Turn off when the schema is migrated by another
    /// tool (`export_migrations`).
    #[serde(default = "defaults::yes")]
    pub migrate: bool,
    /// The job store's tuning.
    #[serde(default)]
    #[config(nested)]
    pub store: PgStoreConfig,
    /// The task API remote workers call.
    #[config(nested)]
    pub tasks: TaskSettings,
    /// Who may call the task API, and how their tokens are checked.
    #[config(nested)]
    pub auth: AuthSettings,
    /// Each remote worker's credential (the token's `sub`, for a ServiceAccount
    /// `system:serviceaccount:<namespace>:<name>`) and what it may serve.
    #[serde(default)]
    #[config(element)]
    pub workers: BTreeMap<String, WorkerSettings>,
    /// The request API host backends call; off when unset.
    #[serde(default)]
    #[config(nested)]
    pub requests: Option<RequestSettings>,
    /// The Prometheus scrape endpoint for the `tabula_*` metrics; off when unset.
    #[serde(default)]
    #[config(nested)]
    pub metrics: Option<MetricsSettings>,
    /// The blob stores, by id: 1 to 64 of `[a-z0-9_-]`. With one store, `placement` may be left
    /// out.
    #[config(element)]
    pub blobs: BTreeMap<String, BlobStoreSettings>,
    /// Where new blobs go when there is more than one store.
    #[serde(default)]
    #[config(nested)]
    pub placement: PlacementSettings,
    /// The key-encryption keys. With `dir`, changes to the mounted Secret are picked up
    /// without a restart.
    #[config(nested)]
    pub keys: KeyRingSettings,
    /// How volumes are named and split.
    #[config(nested)]
    pub archive: ArchiveSettings,
    /// How long and how often a volume can be downloaded.
    #[config(nested)]
    pub terms: Terms,
    /// The server's own workers: planning, assembly, erasure bookkeeping.
    #[config(nested)]
    pub engine: EngineSettings,
    /// The sweeper's timings.
    #[config(nested)]
    pub sweeper: SweeperConfig,
    /// The key erasure-ledger digests are made with: at least 32 bytes of standard base64.
    /// Without it, erasures are not recorded for replay after a backup restore.
    #[serde(default)]
    #[config(secret)]
    pub ledger_key: Option<SecretString>,
    /// The log stream on stdout.
    #[serde(default)]
    #[config(nested)]
    pub telemetry: TelemetrySettings,
}

/// The log stream.
#[derive(Debug, Clone, Deserialize, Describe)]
#[serde(default, deny_unknown_fields)]
pub struct TelemetrySettings {
    /// Which records are written, as `tracing` filter directives: a level (`info`), or a level
    /// per target (`warn,tabula_server=debug`).
    pub log_level: String,
    /// How each record is written: `json`, one object per line, or `plain` text.
    #[config(values)]
    pub log_format: LogFormat,
}

impl Default for TelemetrySettings {
    fn default() -> Self {
        Self {
            log_level: "info".to_owned(),
            log_format: LogFormat::Json,
        }
    }
}

/// How log records are written.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Deserialize, serde::Serialize, Describe)]
#[serde(rename_all = "lowercase")]
pub enum LogFormat {
    /// One JSON object per line, for a log collector.
    #[default]
    Json,
    /// Human-readable text.
    Plain,
}

/// The task API.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct TaskSettings {
    /// Address the gRPC server listens on.
    #[serde(default = "defaults::tasks_listen")]
    pub listen: String,
    /// The key lease tokens are sealed with: 32 bytes of standard base64, the same on every
    /// replica. Changing it invalidates every lease in flight; their tasks are retried.
    #[config(secret)]
    pub lease_token_key: SecretString,
    /// How long a claimed task stays leased without a heartbeat.
    #[serde(with = "terrace_scalars::duration", default = "defaults::lease")]
    #[config(scalar_from = "terrace_scalars::DurationText")]
    pub lease: Duration,
    /// Longest a claim waits for work before answering with none.
    #[serde(with = "terrace_scalars::duration", default = "defaults::max_wait")]
    #[config(scalar_from = "terrace_scalars::DurationText")]
    pub max_wait: Duration,
    /// Most tasks one claim returns.
    #[serde(default = "defaults::max_claim")]
    #[config(range(min = 1))]
    pub max_claim: u32,
    /// Largest part a remote extract may produce, in bytes; the archive's volume cap is checked
    /// against it.
    #[serde(default = "defaults::max_part_bytes")]
    #[config(range(min = 1))]
    pub max_part_bytes: u64,
}

/// How bearer tokens are checked.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct AuthSettings {
    /// The token issuer (`iss`): in Kubernetes, the API server's service-account issuer.
    #[config(scalar_from = "terrace_scalars::UrlText")]
    pub issuer: String,
    /// The audience tokens must be minted for (`aud`).
    #[serde(default = "defaults::audience")]
    pub audience: String,
    /// The issuer's key set; discovered from the issuer when unset.
    #[serde(default)]
    #[config(scalar_from = "terrace_scalars::UrlText")]
    pub jwks_uri: Option<String>,
    /// CA bundle for the issuer, such as the cluster CA.
    #[serde(default)]
    pub ca_path: Option<PathBuf>,
    /// A token file sent when fetching keys, for an issuer that serves them only to
    /// authenticated callers (the Kubernetes API server).
    #[serde(default)]
    pub bearer_token_path: Option<PathBuf>,
    /// Fall back to the cluster's TokenReview API when the key set cannot be fetched. Needs
    /// the `system:auth-delegator` ClusterRole.
    #[serde(default)]
    pub token_review: bool,
    /// Longest a key fetch or token review may take.
    #[serde(with = "terrace_scalars::duration", default = "defaults::auth_timeout")]
    #[config(scalar_from = "terrace_scalars::DurationText")]
    pub timeout: Duration,
}

/// What one remote worker may serve.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct WorkerSettings {
    /// The sections it may register and serve; each has one owner.
    pub sections: Vec<String>,
    /// The tenants whose restrictions it may watch; every tenant when unset.
    #[serde(default)]
    pub tenants: Option<Vec<String>>,
}

/// The metrics endpoint.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct MetricsSettings {
    /// Address the scrape endpoint (`GET /metrics`) listens on. It has no authentication: keep
    /// it on the cluster network.
    #[serde(default = "defaults::metrics_listen")]
    pub listen: String,
}

/// The request API.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct RequestSettings {
    /// Address the HTTP server listens on.
    #[serde(default = "defaults::requests_listen")]
    pub listen: String,
    /// The host backends allowed to act for their subjects, by credential, each with the
    /// tenants it may act in.
    #[config(element)]
    pub hosts: BTreeMap<String, HostSettings>,
    /// How volumes are handed over.
    #[serde(default)]
    #[config(nested)]
    pub delivery: DeliverySettings,
    /// How long a minted ticket can be redeemed; at most an hour.
    #[serde(with = "terrace_scalars::duration", default = "defaults::ticket_ttl")]
    #[config(scalar_from = "terrace_scalars::DurationText")]
    pub ticket_ttl: Duration,
    /// Attempts per task of a requested job.
    #[serde(default = "defaults::max_attempts")]
    #[config(range(min = 1))]
    pub max_attempts: u32,
    /// The class the requested jobs' singleton tasks run in; one of the engine's classes.
    #[config(scalar_from = "tabula_core::config::TaskClassText")]
    pub singleton_class: TaskClass,
    /// Key tickets are digested with (HMAC-SHA-256): at least 32 bytes of standard base64.
    /// Plain SHA-256 when unset.
    #[serde(default)]
    #[config(secret)]
    pub ticket_key: Option<SecretString>,
}

/// One host backend.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct HostSettings {
    /// The tenants it may act in; every tenant when unset.
    #[serde(default)]
    pub tenants: Option<Vec<String>>,
}

/// The server's own workers.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct EngineSettings {
    /// What they claim: the job's own classes, never a remote section's `svc.` class.
    #[config(nested)]
    pub profile: WorkerProfile,
    /// Their timings.
    #[config(nested)]
    pub runtime: RuntimeConfig,
    /// How often the section catalog is read.
    #[serde(with = "terrace_scalars::duration", default = "defaults::refresh")]
    #[config(scalar_from = "terrace_scalars::DurationText")]
    pub refresh: Duration,
    /// How long a section's service may go without claiming or registering before the section
    /// is marked gone.
    #[serde(with = "terrace_scalars::duration", default = "defaults::gone_after")]
    #[config(scalar_from = "terrace_scalars::DurationText")]
    pub gone_after: Duration,
    /// What happens to a gone section's tasks: `fail` the job, or `skip_exports`.
    #[serde(default)]
    #[config(values)]
    pub gone: GonePolicy,
}

mod defaults {
    use std::time::Duration;

    pub(super) const fn yes() -> bool {
        true
    }
    pub(super) const fn max_connections() -> u32 {
        16
    }
    pub(super) fn tasks_listen() -> String {
        "0.0.0.0:50051".to_owned()
    }
    pub(super) fn requests_listen() -> String {
        "0.0.0.0:8080".to_owned()
    }
    pub(super) fn metrics_listen() -> String {
        "0.0.0.0:9090".to_owned()
    }
    pub(super) const fn lease() -> Duration {
        Duration::from_mins(1)
    }
    pub(super) const fn max_wait() -> Duration {
        Duration::from_secs(20)
    }
    pub(super) const fn max_claim() -> u32 {
        16
    }
    pub(super) const fn max_part_bytes() -> u64 {
        64 << 20
    }
    pub(super) fn audience() -> String {
        "tabula".to_owned()
    }
    pub(super) const fn auth_timeout() -> Duration {
        Duration::from_secs(10)
    }
    pub(super) const fn ticket_ttl() -> Duration {
        Duration::from_mins(5)
    }
    pub(super) const fn max_attempts() -> u32 {
        5
    }
    pub(super) const fn refresh() -> Duration {
        Duration::from_secs(30)
    }
    pub(super) const fn gone_after() -> Duration {
        Duration::from_hours(24)
    }
}

/// [`Config`], checked and turned into what the server's parts take. Blob stores are opened;
/// nothing connects to the database or the issuer yet.
pub struct Built {
    /// For the pool.
    pub database_url: SecretString,
    /// For the pool.
    pub max_connections: u32,
    /// Whether to migrate at startup.
    pub migrate: bool,
    /// For `PgJobStore::new`.
    pub store: PgStoreConfig,
    /// The task API's address.
    pub tasks_listen: SocketAddr,
    /// For `TaskApi::new`.
    pub tasks: TaskApiConfig,
    /// For `TaskApi::new`.
    pub grants: GrantKey,
    /// For `TaskApi::new`.
    pub scopes: Scopes,
    /// The token checks to build.
    pub auth: AuthSettings,
    /// The request API, when served.
    pub requests: Option<BuiltRequests>,
    /// The metrics endpoint's address, when served.
    pub metrics_listen: Option<SocketAddr>,
    /// Every store, with the placement over them.
    pub blobs: BlobStores,
    /// The key ring's settings, opened by `main` (it may watch a directory).
    pub keys: KeyRingSettings,
    /// For `Engine::new`.
    pub engine: EngineConfig,
    /// For `Sweeper::new`.
    pub sweeper: SweeperConfig,
    /// For `EngineParts::ledger`.
    pub ledger: Option<Arc<LedgerKey>>,
}

/// The request API's part of [`Built`].
pub struct BuiltRequests {
    /// Its address.
    pub listen: SocketAddr,
    /// The hosts and their tenants, for `HostAuthenticate`.
    pub hosts: Vec<(Principal, Option<BTreeSet<TenantId>>)>,
    /// Checked against the stores by `main`, in `Delivery::new`.
    pub delivery: DeliverySettings,
    /// For `RequestPolicy`.
    pub ticket_ttl: Duration,
    /// For `RequestPolicy`.
    pub max_attempts: u32,
    /// For `RequestPolicy`.
    pub singleton_class: TaskClass,
    /// For `RequestApi::new`.
    pub hasher: TicketHasher,
}

impl std::fmt::Debug for Built {
    // By hand: neither the stores nor the keys have a `Debug` worth printing.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Built")
            .field("database_url", &self.database_url)
            .field("tasks_listen", &self.tasks_listen)
            .field("tasks", &self.tasks)
            .field("scopes", &self.scopes)
            .field("engine", &self.engine.profile)
            .field("requests", &self.requests.as_ref().map(|r| r.listen))
            .finish_non_exhaustive()
    }
}

/// Why a loaded [`Config`] cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    /// A setting holds a value outside what it accepts.
    #[error("{key}: {reason}")]
    Invalid {
        /// The key, as configuration spells it.
        key: &'static str,
        /// What is wrong with it.
        reason: String,
    },
    /// The engine's profile cannot run.
    #[error("engine.profile: {0}")]
    Profile(#[from] ProfileError),
    /// The engine's timings do not fit together.
    #[error("engine.runtime: {0}")]
    Runtime(#[from] InvalidRuntimeConfig),
    /// The store tuning cannot work.
    #[error("store: {0}")]
    Store(#[from] InvalidPgStoreConfig),
    /// The sweeper timings cannot work.
    #[error("sweeper: {0}")]
    Sweeper(#[from] InvalidSweeperConfig),
    /// A blob store cannot be opened.
    #[error("blobs.{0}: {1}")]
    Blobs(String, OpenBlobStoreError),
    /// The placement does not make a policy.
    #[error("placement: {0}")]
    Placement(#[from] InvalidPlacement),
    /// The stores cannot be placed over.
    #[error("blobs: {0}")]
    Stores(#[from] InvalidStores),
    /// The archive settings cannot work.
    #[error("archive: {0}")]
    Archive(#[from] InvalidArchiveConfig),
    /// The download terms cannot be recorded.
    #[error("terms: {0}")]
    Terms(#[from] InvalidTerms),
    /// The key ring is unusable.
    #[error("keys: {0}")]
    Keys(#[from] KeyRingSettingsError),
}

#[expect(
    clippy::needless_pass_by_value,
    reason = "takes the owned errors of `map_err` callbacks"
)]
fn invalid(key: &'static str, reason: impl ToString) -> BuildError {
    BuildError::Invalid {
        key,
        reason: reason.to_string(),
    }
}

fn address(key: &'static str, text: &str) -> Result<SocketAddr, BuildError> {
    text.parse().map_err(|e| invalid(key, e))
}

fn secret_bytes(key: &'static str, secret: &SecretString) -> Result<SecretSlice<u8>, BuildError> {
    base64::engine::general_purpose::STANDARD
        .decode(secret.expose_secret().trim())
        .map(SecretSlice::from)
        // The decoder's message names the offending byte, never the secret.
        .map_err(|e| invalid(key, format!("not standard base64: {e}")))
}

fn tenants(
    key: &'static str,
    list: Option<&[String]>,
) -> Result<Option<BTreeSet<TenantId>>, BuildError> {
    list.map(|list| {
        list.iter()
            .map(|t| TenantId::new(t.clone()).map_err(|e| invalid(key, e)))
            .collect()
    })
    .transpose()
}

impl Config {
    /// Checks every section and opens the blob stores.
    ///
    /// # Errors
    /// The [`BuildError`] of the first setting that does not pass.
    pub fn build(self) -> Result<Built, BuildError> {
        let profile = &self.engine.profile;
        let heartbeat = profile.lease / 3;
        if heartbeat.is_zero() {
            return Err(BuildError::Profile(ProfileError::LeaseTooShort {
                lease: profile.lease,
                heartbeat,
            }));
        }
        profile.validate(heartbeat)?;
        self.engine.runtime.validate(profile)?;
        if let Some(class) = profile
            .classes
            .iter()
            .find(|c| c.as_str().starts_with(tabula_core::REMOTE_CLASS_PREFIX))
        {
            return Err(invalid(
                "engine.profile.classes",
                format!("{class} is a remote section's class, which only its service runs"),
            ));
        }
        self.store.validate()?;
        self.sweeper.validate()?;
        self.terms.validate()?;
        if self.max_connections == 0 {
            return Err(invalid("max_connections", "at least 1"));
        }

        let tasks = self.tasks.build()?;
        let grants = GrantKey::new(&secret_bytes(
            "tasks.lease_token_key",
            &self.tasks.lease_token_key,
        )?)
        .map_err(|e| invalid("tasks.lease_token_key", e))?;
        let scopes = Scopes::new(
            self.workers
                .iter()
                .map(|(principal, worker)| {
                    let mut scope = Scope::new(worker.sections.iter().cloned());
                    if let Some(tenants) = tenants("workers.tenants", worker.tenants.as_deref())? {
                        scope = scope.with_tenants(tenants);
                    }
                    Ok((Principal::new(principal.clone()), scope))
                })
                .collect::<Result<Vec<_>, BuildError>>()?,
        );
        scopes.validate().map_err(|e| invalid("workers", e))?;

        let requests = self.requests.map(|r| r.build(profile)).transpose()?;
        let blobs = open_blobs(&self.blobs, &self.placement)?;
        let archive = self.archive.into_config(tasks.upload.max_part_bytes)?;
        // Read once here so a bad ring fails the configuration check, not the first job.
        self.keys.load()?;
        let ledger = self
            .ledger_key
            .as_ref()
            .map(|key| {
                let bytes = secret_bytes("ledger_key", key)?;
                LedgerKey::new(SecretBox::new(bytes.expose_secret().into()))
                    .map(Arc::new)
                    .map_err(|e| invalid("ledger_key", e))
            })
            .transpose()?;
        let mut engine = EngineConfig::new(
            self.engine.profile,
            self.engine.runtime,
            archive,
            self.terms,
        );
        engine.refresh = self.engine.refresh;
        engine.gone_after = self.engine.gone_after;
        engine.gone = self.engine.gone;
        Ok(Built {
            database_url: self.database_url,
            max_connections: self.max_connections,
            migrate: self.migrate,
            store: self.store,
            tasks_listen: address("tasks.listen", &self.tasks.listen)?,
            tasks,
            grants,
            scopes,
            auth: self.auth,
            requests,
            metrics_listen: self
                .metrics
                .as_ref()
                .map(|m| address("metrics.listen", &m.listen))
                .transpose()?,
            blobs,
            keys: self.keys,
            engine,
            sweeper: self.sweeper,
            ledger,
        })
    }

    /// The ring as `main` opens it; for tests and the check command.
    #[must_use]
    pub fn keys(&self) -> &KeyRingSettings {
        &self.keys
    }
}

impl TaskSettings {
    fn build(&self) -> Result<TaskApiConfig, BuildError> {
        if self.lease < Duration::from_secs(3) {
            return Err(invalid("tasks.lease", "at least 3s"));
        }
        if self.max_wait >= self.lease {
            return Err(invalid("tasks.max_wait", "shorter than the lease"));
        }
        let mut config = TaskApiConfig::default();
        config.lease = self.lease;
        config.max_wait = self.max_wait;
        config.max_claim = self.max_claim;
        let mut upload = UploadLimits::default();
        upload.max_part_bytes = self.max_part_bytes;
        config.upload = upload;
        Ok(config)
    }
}

impl RequestSettings {
    fn build(self, profile: &WorkerProfile) -> Result<BuiltRequests, BuildError> {
        if !profile.classes.contains(&self.singleton_class) {
            return Err(invalid(
                "requests.singleton_class",
                "not one of engine.profile.classes: no worker would plan the jobs",
            ));
        }
        if self.hosts.is_empty() {
            return Err(invalid("requests.hosts", "name at least one host"));
        }
        let hosts = self
            .hosts
            .iter()
            .map(|(principal, host)| {
                Ok((
                    Principal::new(principal.clone()),
                    tenants("requests.hosts.tenants", host.tenants.as_deref())?,
                ))
            })
            .collect::<Result<Vec<_>, BuildError>>()?;
        let scheme = match &self.ticket_key {
            None => TicketScheme::Sha256,
            Some(key) => {
                let bytes = secret_bytes("requests.ticket_key", key)?;
                TicketScheme::hmac(SecretBox::new(bytes.expose_secret().into()))
                    .map_err(|e| invalid("requests.ticket_key", e))?
            }
        };
        Ok(BuiltRequests {
            listen: address("requests.listen", &self.listen)?,
            hosts,
            delivery: self.delivery,
            ticket_ttl: self.ticket_ttl,
            max_attempts: self.max_attempts,
            singleton_class: self.singleton_class,
            hasher: TicketHasher::new(scheme, None),
        })
    }
}

fn open_blobs(
    settings: &BTreeMap<String, BlobStoreSettings>,
    placement: &PlacementSettings,
) -> Result<BlobStores, BuildError> {
    let mut stores: Vec<(StoreId, Arc<dyn BlobStore>)> = Vec::new();
    for (id, store) in settings {
        let opened = store
            .open(Access::ReadWrite)
            .map_err(|e| BuildError::Blobs(id.clone(), e))?;
        let id = StoreId::new(id.clone()).map_err(|e| invalid("blobs", e))?;
        stores.push((id, opened));
    }
    if stores.is_empty() {
        return Err(invalid("blobs", "name at least one store"));
    }
    let policy: Arc<dyn Placement> = if *placement != PlacementSettings::default() {
        placement.build()?
    } else if let [(id, _)] = stores.as_slice() {
        // Recorded under the operator's id, so adding a placement later keeps old blobs found.
        Arc::new(Single(id.clone()))
    } else {
        return Err(invalid("placement", "several stores need a placement"));
    };
    Ok(BlobStores::new(stores, policy)?)
}

/// The defaults a schema rendering shows, for the sections and keys that have them.
///
/// Not a whole [`Config`]: keys without a default are the operator's to choose, and a rendering
/// that showed a value for them would suggest one nobody chose.
#[must_use]
pub fn documented_defaults() -> serde_json::Value {
    serde_json::json!({
        "max_connections": defaults::max_connections(),
        "migrate": defaults::yes(),
        "store": PgStoreConfig::default(),
        "tasks": {
            "listen": defaults::tasks_listen(),
            "lease": terrace_scalars::duration::format(defaults::lease()),
            "max_wait": terrace_scalars::duration::format(defaults::max_wait()),
            "max_claim": defaults::max_claim(),
            "max_part_bytes": defaults::max_part_bytes(),
        },
        "auth": {
            "audience": defaults::audience(),
            "token_review": false,
            "timeout": terrace_scalars::duration::format(defaults::auth_timeout()),
        },
        // Defaults that apply once the section is set; the sections themselves are off by default.
        "requests": {
            "listen": defaults::requests_listen(),
            "delivery": DeliverySettings::default(),
            "ticket_ttl": terrace_scalars::duration::format(defaults::ticket_ttl()),
            "max_attempts": defaults::max_attempts(),
        },
        "metrics": {
            "listen": defaults::metrics_listen(),
        },
        "engine": {
            "refresh": terrace_scalars::duration::format(defaults::refresh()),
            "gone_after": terrace_scalars::duration::format(defaults::gone_after()),
            "gone": GonePolicy::default(),
        },
        "telemetry": {
            "log_level": TelemetrySettings::default().log_level,
            "log_format": TelemetrySettings::default().log_format,
        },
    })
}
