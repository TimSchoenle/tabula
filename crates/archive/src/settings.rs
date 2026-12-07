//! Archive settings and the key ring as configuration names them (`serde` feature).

use std::collections::BTreeMap;
use std::path::PathBuf;

use secrecy::SecretString;

use crate::assemble::{ArchiveConfig, InvalidArchiveConfig};
use crate::key_dir::{KeyRingDir, LoadKeyRingError};
use crate::keys::{AesKeyRing, InvalidKeyRing};
use crate::zip::DEFAULT_LEVEL;

/// The configurable part of [`ArchiveConfig`].
///
/// The size the host caps its parts at is not configuration but a property of its sections, so
/// [`into_config`](Self::into_config) takes it and checks the volume cap against it.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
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
}

const fn default_level() -> u32 {
    DEFAULT_LEVEL
}

impl ArchiveSettings {
    /// The level `compression_level` defaults to.
    pub const DEFAULT_COMPRESSION_LEVEL: u32 = DEFAULT_LEVEL;

    /// The archive configuration, for parts of at most `part_max_bytes`.
    ///
    /// # Errors
    /// [`InvalidArchiveConfig`] for a malformed prefix, a cap below four parts, or a level above
    /// 9.
    pub fn into_config(self, part_max_bytes: u64) -> Result<ArchiveConfig, InvalidArchiveConfig> {
        ArchiveConfig::new(&self.prefix, self.volume_max_bytes, part_max_bytes)?
            .with_compression_level(self.compression_level)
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
