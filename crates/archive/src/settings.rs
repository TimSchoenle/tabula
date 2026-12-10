//! Archive settings and the key ring as configuration names them (`serde` feature).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

use secrecy::SecretString;
use tabula_core::DeliveryFormat;

use crate::assemble::{ArchiveConfig, DEFAULT_COMPRESSION_MEMORY, InvalidArchiveConfig};
use crate::deliver::{DEFAULT_REDIRECT_TTL, DeliveryChannel};
use crate::encode::ExportEncoding;
use crate::key_dir::{KeyRingDir, LoadKeyRingError};
use crate::keys::{AesKeyRing, InvalidKeyRing};
use crate::report::{InvalidReportKey, ReportKey};
use crate::zip::DEFAULT_LEVEL;

/// The configurable part of [`ArchiveConfig`].
///
/// The size the host caps its parts at is not configuration but a property of its sections, so
/// [`into_config`](Self::into_config) takes it and checks the volume cap against it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct ArchiveSettings {
    /// Start of every volume's file name: 1 to 32 of `[a-z0-9-]`.
    pub prefix: String,
    /// Largest volume, in bytes; at least four parts of the largest size.
    #[cfg_attr(feature = "describe", config(range(min = 1)))]
    pub volume_max_bytes: u64,
    /// DEFLATE level of every entry: 0 stores, 9 compresses hardest.
    #[serde(default = "default_level")]
    #[cfg_attr(feature = "describe", config(range(min = 0, max = 9)))]
    pub compression_level: u32,
    /// How volumes are packaged: `sealed` for the host to open and stream, or `aes_zip` for a
    /// password-protected ZIP the blob store can serve.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(values))]
    pub format: DeliveryFormat,
    /// Parts of a volume compressed at once, each on its own blocking thread.
    #[serde(default = "default_parallel_entries")]
    #[cfg_attr(feature = "describe", config(range(min = 1, max = 64)))]
    pub parallel_entries: u32,
    /// About how many bytes compression may hold: 3 MiB per parallel entry at least.
    #[serde(default = "default_compression_memory")]
    #[cfg_attr(feature = "describe", config(range(min = 3_145_728)))]
    pub compression_memory: u64,
    /// How rows are written into part entries: `ndjson` as stored, `json` as one array per
    /// part, or `csv` with a header row.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(values))]
    pub encoding: ExportEncoding,
}

const fn default_level() -> u32 {
    DEFAULT_LEVEL
}

const fn default_parallel_entries() -> u32 {
    ArchiveSettings::DEFAULT_PARALLEL_ENTRIES
}

const fn default_compression_memory() -> u64 {
    DEFAULT_COMPRESSION_MEMORY
}

impl ArchiveSettings {
    /// The level `compression_level` defaults to.
    pub const DEFAULT_COMPRESSION_LEVEL: u32 = DEFAULT_LEVEL;
    /// The number `parallel_entries` defaults to: one part after the other.
    pub const DEFAULT_PARALLEL_ENTRIES: u32 = 1;

    /// Volumes named from `prefix`, of at most `volume_max_bytes`, with every other setting at
    /// the default configuration falls back to.
    #[must_use]
    pub fn new(prefix: impl Into<String>, volume_max_bytes: u64) -> Self {
        Self {
            prefix: prefix.into(),
            volume_max_bytes,
            compression_level: default_level(),
            format: DeliveryFormat::default(),
            parallel_entries: default_parallel_entries(),
            compression_memory: default_compression_memory(),
            encoding: ExportEncoding::default(),
        }
    }

    /// The archive configuration, for parts of at most `part_max_bytes`.
    ///
    /// # Errors
    /// [`InvalidArchiveConfig`] for a malformed prefix, a cap below four parts, a level above
    /// 9, or parallel compression settings
    /// [`with_parallel_compression`](ArchiveConfig::with_parallel_compression) refuses.
    pub fn into_config(self, part_max_bytes: u64) -> Result<ArchiveConfig, InvalidArchiveConfig> {
        ArchiveConfig::new(&self.prefix, self.volume_max_bytes, part_max_bytes)?
            .with_compression_level(self.compression_level)?
            .with_format(self.format)
            .with_encoding(self.encoding)
            .with_parallel_compression(self.parallel_entries, self.compression_memory)
    }
}

/// Which way [`DeliverySettings`] hands volumes over.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "snake_case")]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub enum ChannelKind {
    /// [`DeliveryChannel::HostStream`].
    #[default]
    HostStream,
    /// [`DeliveryChannel::PresignedRedirect`].
    PresignedRedirect,
}

/// The configurable part of [`Delivery`](crate::Delivery): how a process that serves downloads
/// hands volumes over. Checked against the stores when [`Delivery::new`](crate::Delivery::new)
/// builds it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct DeliverySettings {
    /// `host_stream`, or `presigned_redirect` for AES ZIP volumes served by the blob store.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(values))]
    pub channel: ChannelKind,
    /// How long a redirect URL stays valid, minted anew per download; 1s to 1h.
    #[serde(with = "terrace_scalars::duration", default = "default_redirect_ttl")]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub redirect_ttl: Duration,
}

const fn default_redirect_ttl() -> Duration {
    DEFAULT_REDIRECT_TTL
}

impl Default for DeliverySettings {
    fn default() -> Self {
        Self {
            channel: ChannelKind::default(),
            redirect_ttl: DEFAULT_REDIRECT_TTL,
        }
    }
}

impl DeliverySettings {
    /// The channel these settings name.
    #[must_use]
    pub const fn channel(&self) -> DeliveryChannel {
        match self.channel {
            ChannelKind::HostStream => DeliveryChannel::HostStream,
            ChannelKind::PresignedRedirect => DeliveryChannel::PresignedRedirect {
                ttl: self.redirect_ttl,
            },
        }
    }
}

/// Where the key-encryption keys come from: a directory a Kubernetes Secret is mounted at, or
/// the keys themselves.
///
/// Set exactly one of `dir` and `keys`. With `dir`, the directory names the current key itself
/// ([`KeyRingDir`]), and a host that wants changes picked up without a restart builds a
/// [`ReloadingKeyRing`](crate::ReloadingKeyRing) from [`dir`](Self::dir). With `keys`, `current`
/// names the key that wraps new data keys.
///
/// Serializing writes the directory and the current id, never key material.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct KeyRingSettings {
    /// Directory holding one file per key and a `current` file, as a mounted Secret lays it out.
    #[serde(default)]
    pub dir: Option<PathBuf>,
    /// Id of the key that wraps new data keys, when `keys` holds the ring.
    #[serde(default)]
    pub current: Option<String>,
    /// The keys, by id, each 32 bytes of standard base64. Previous keys stay listed until no
    /// data key wrapped with them remains.
    #[serde(default, skip_serializing)]
    #[cfg_attr(feature = "describe", config(secret))]
    pub keys: BTreeMap<String, SecretString>,
}

/// Error returned when [`KeyRingSettings`] do not name a usable ring.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum KeyRingSettingsError {
    /// Both or neither of `dir` and `keys` are set.
    #[error("set exactly one of `dir` and `keys`")]
    Source,
    /// `keys` is set but `current` is not.
    #[error("`keys` needs `current`, the id of the key that wraps new data keys")]
    NoCurrent,
    /// The inline keys do not make a ring.
    #[error(transparent)]
    Invalid(#[from] InvalidKeyRing),
    /// The directory could not be read into a ring.
    #[error(transparent)]
    Load(#[from] LoadKeyRingError),
}

impl KeyRingSettings {
    /// The directory, when the ring is read from one.
    ///
    /// # Errors
    /// [`KeyRingSettingsError::Source`] when not exactly one of `dir` and `keys` is set.
    pub fn dir(&self) -> Result<Option<KeyRingDir>, KeyRingSettingsError> {
        match (&self.dir, self.keys.is_empty()) {
            (Some(dir), true) => Ok(Some(KeyRingDir::new(dir))),
            (None, false) => Ok(None),
            _ => Err(KeyRingSettingsError::Source),
        }
    }

    /// Reads the ring once, from the directory or the inline keys.
    ///
    /// # Errors
    /// [`KeyRingSettingsError::Source`] when not exactly one source is set,
    /// [`KeyRingSettingsError::NoCurrent`] for inline keys without `current`, and the source's
    /// own error when its keys do not make a ring.
    pub fn load(&self) -> Result<AesKeyRing, KeyRingSettingsError> {
        if let Some(dir) = self.dir()? {
            return Ok(dir.load()?);
        }
        let current = self
            .current
            .as_deref()
            .ok_or(KeyRingSettingsError::NoCurrent)?;
        Ok(AesKeyRing::from_base64(
            current,
            self.keys.iter().map(|(id, key)| (id.as_str(), key)),
        )?)
    }
}

/// The key audit reports are signed with ([`ReportKey`]), as configuration names it.
/// Serializing writes the id, never the seed.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct ReportKeySettings {
    /// The id the public key is published under: 1 to 64 of `[A-Za-z0-9._-]`.
    pub id: String,
    /// The Ed25519 seed: 32 bytes of standard base64.
    #[serde(skip_serializing)]
    #[cfg_attr(feature = "describe", config(secret))]
    pub seed: SecretString,
}

impl ReportKeySettings {
    /// The key named `id` with the base64 `seed`, checked by [`into_key`](Self::into_key).
    #[must_use]
    pub fn new(id: impl Into<String>, seed: SecretString) -> Self {
        Self {
            id: id.into(),
            seed,
        }
    }

    /// The signing key.
    ///
    /// # Errors
    /// [`InvalidReportKey`] for a malformed id or a seed that is not 32 bytes of base64.
    pub fn into_key(self) -> Result<ReportKey, InvalidReportKey> {
        ReportKey::from_base64(&self.id, &self.seed)
    }
}
