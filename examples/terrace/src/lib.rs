//! tabula's settings loaded with terrace-config: the configuration type a worker process would
//! write, and the step that checks it and turns it into what tabula's constructors take.
//!
//! tabula itself never depends on terrace-config. Its `describe` features implement
//! `terrace_describe::Describe` on the settings types, so a root like [`Config`] can nest them,
//! and terrace-config renders their keys with the application's own.

use std::sync::Arc;
use std::time::Duration;

use secrecy::SecretString;
use serde::Deserialize;
use tabula_archive::{
    AesKeyRing, ArchiveConfig, ArchiveSettings, InvalidArchiveConfig, InvalidTerms,
    KeyRingSettings, KeyRingSettingsError, Terms,
};
use tabula_blob::{Access, BlobStoreSettings, OpenBlobStoreError};
use tabula_core::{BlobStore, ProfileError, TaskClass, WorkerProfile};
use tabula_runtime::{InvalidRuntimeConfig, InvalidSweeperConfig, RuntimeConfig, SweeperConfig};
use tabula_store_pg::{InvalidPgStoreConfig, PgStoreConfig};
use terrace_config::Terrace;
use terrace_config::schema::Describe;

/// The prefix every layer's names derive from: `TABULA_CONFIG`, `TABULA_WORKER__LEASE`,
/// `TABULA_SECRETS_DIR`.
pub const PREFIX: &str = "TABULA_";

/// The largest part the host's sections write, in bytes. A property of the sections, not
/// configuration: the volume cap is checked against it.
pub const PART_MAX_BYTES: u64 = 64 * 1024 * 1024;

/// The heartbeat a worker derives from its lease (a third of it), for checking the profile.
#[must_use]
pub fn heartbeat_for(profile: &WorkerProfile) -> Duration {
    profile.lease / 3
}

/// The loader, shared by the service and its schema generator so both spell keys the same way.
#[must_use]
pub fn loader() -> Terrace {
    Terrace::new(PREFIX)
}

/// A worker process's configuration, as far as tabula is concerned.
#[derive(Debug, Deserialize, Describe)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The Postgres URL of the job store. Supply it from the secrets directory or a `_FILE`
    /// variable, never from the TOML file.
    #[config(secret)]
    pub database_url: SecretString,
    /// What this worker claims.
    #[config(nested)]
    pub worker: WorkerProfile,
    /// The worker's timings.
    #[config(nested)]
    pub runtime: RuntimeConfig,
    /// The job store's tuning.
    #[config(nested)]
    #[serde(default)]
    pub store: PgStoreConfig,
    /// The sweeper's timings.
    #[config(nested)]
    pub sweeper: SweeperConfig,
    /// Where parts and volumes are stored.
    #[config(nested)]
    pub blobs: BlobStoreSettings,
    /// How volumes are named and split.
    #[config(nested)]
    pub archive: ArchiveSettings,
    /// How long and how often a volume can be downloaded.
    #[config(nested)]
    pub terms: Terms,
    /// The key-encryption keys.
    #[config(nested)]
    pub keys: KeyRingSettings,
}

/// [`Config`], checked and turned into what tabula's constructors take.
pub struct Built {
    /// For `PgJobStore::connect`; the pool is the host's.
    pub database_url: SecretString,
    /// For `Worker::new`.
    pub worker: WorkerProfile,
    /// For `Worker::new`.
    pub runtime: RuntimeConfig,
    /// For `PgJobStore::new`.
    pub store: PgStoreConfig,
    /// For `Sweeper::new`.
    pub sweeper: SweeperConfig,
    /// The opened blob store.
    pub blobs: Arc<dyn BlobStore>,
    /// For `assemble`.
    pub archive: ArchiveConfig,
    /// For `assemble`.
    pub terms: Terms,
    /// For `Worker::with_part_keys` and `assemble`.
    pub keys: AesKeyRing,
}

impl std::fmt::Debug for Built {
    // By hand: `dyn BlobStore` has no `Debug`. The key ring and the URL print redacted.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Built")
            .field("database_url", &self.database_url)
            .field("worker", &self.worker)
            .field("runtime", &self.runtime)
            .field("store", &self.store)
            .field("sweeper", &self.sweeper)
            .field("archive", &self.archive)
            .field("terms", &self.terms)
            .field("keys", &self.keys)
            .finish_non_exhaustive()
    }
}

/// Why a loaded [`Config`] cannot be used.
#[derive(Debug, thiserror::Error)]
pub enum BuildError {
    /// The worker profile cannot run.
    #[error("worker: {0}")]
    Worker(#[from] ProfileError),
    /// The runtime timings do not fit together.
    #[error("runtime: {0}")]
    Runtime(#[from] InvalidRuntimeConfig),
    /// The store tuning cannot work.
    #[error("store: {0}")]
    Store(#[from] InvalidPgStoreConfig),
    /// The sweeper timings cannot work.
    #[error("sweeper: {0}")]
    Sweeper(#[from] InvalidSweeperConfig),
    /// The blob store cannot be opened.
    #[error("blobs: {0}")]
    Blobs(#[from] OpenBlobStoreError),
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

impl Config {
    /// Checks every section and opens what it names.
    ///
    /// # Errors
    /// The [`BuildError`] of the first section that does not pass its `validate`.
    pub fn build(self) -> Result<Built, BuildError> {
        let heartbeat = heartbeat_for(&self.worker);
        // `Worker::run` refuses a lease too short to derive any heartbeat from; refuse it here
        // too, rather than build a configuration that fails at the first run.
        if heartbeat.is_zero() {
            return Err(BuildError::Worker(ProfileError::LeaseTooShort {
                lease: self.worker.lease,
                heartbeat,
            }));
        }
        self.worker.validate(heartbeat)?;
        self.runtime.validate(&self.worker)?;
        self.store.validate()?;
        self.sweeper.validate()?;
        self.terms.validate()?;
        Ok(Built {
            blobs: self.blobs.open(Access::ReadWrite)?,
            archive: self.archive.into_config(PART_MAX_BYTES)?,
            keys: self.keys.load()?,
            database_url: self.database_url,
            worker: self.worker,
            runtime: self.runtime,
            store: self.store,
            sweeper: self.sweeper,
            terms: self.terms,
        })
    }
}

/// The defaults a schema rendering shows: those of the sections that have them.
///
/// Not a whole [`Config`]: the profile, the terms and the timings without defaults are the
/// operator's to choose, and a rendering that showed a value for them would suggest one nobody
/// chose. Each section is built around placeholders that are then removed.
///
/// # Panics
/// Not in practice: the placeholders are valid literals, and every section serializes to plain
/// values.
#[must_use]
pub fn documented_defaults() -> serde_json::Value {
    let class = TaskClass::new("placeholder").expect("a valid class literal");
    let runtime = RuntimeConfig::new(class.clone(), class, 1);
    let sweeper = SweeperConfig::new(Duration::from_secs(1), Duration::from_secs(1));
    let archive = {
        let mut v = ArchiveSettings::new(String::new(), 0);
        v.compression_level = ArchiveSettings::DEFAULT_COMPRESSION_LEVEL;
        v.format = tabula_core::DeliveryFormat::default();
        v.parallel_entries = ArchiveSettings::DEFAULT_PARALLEL_ENTRIES;
        v.compression_memory = tabula_archive::DEFAULT_COMPRESSION_MEMORY;
        v.encoding = tabula_archive::ExportEncoding::default();
        v
    };
    serde_json::json!({
        "runtime": without(&runtime, &["light_class", "heavy_class", "heavy_cost"]),
        "store": PgStoreConfig::default(),
        "sweeper": without(&sweeper, &["interval", "orphan_grace"]),
        "archive": without(&archive, &["prefix", "volume_max_bytes"]),
    })
}

fn without(section: &impl serde::Serialize, keys: &[&str]) -> serde_json::Value {
    let mut value = serde_json::to_value(section).expect("settings serialize");
    if let Some(object) = value.as_object_mut() {
        for key in keys {
            object.remove(*key);
        }
    }
    value
}
