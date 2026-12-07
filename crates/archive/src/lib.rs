//! Encrypted ZIP64 volumes for the data-subject-request engine: writing, sealing and opening them.
//!
//! [`assemble`] turns a job's NDJSON parts into ZIP64 volumes with a manifest and a README built
//! from each section's description, and seals each volume with chunked AES-256-GCM under a
//! per-volume data key wrapped by a [`tabula_core::KeyProvider`]. [`open_volume`] and
//! [`open_volume_range`] authenticate as they decrypt. [`PartKey`] seals the extract parts at
//! rest under one data key per job. See `README.md`.

mod assemble;
mod key_dir;
mod keys;
mod manifest;
pub mod metrics;
mod part;
mod plan;
mod readme;
mod seal;
#[cfg(feature = "serde")]
mod settings;
#[cfg(feature = "testing")]
pub mod testing;
mod zip;

pub use assemble::{
    ArchiveConfig, ArchiveError, ArchiveJob, InvalidArchiveConfig, InvalidTerms, MAX_TTL, Terms,
    assemble, volume_file_name,
};
pub use key_dir::{CURRENT_FILE, KeyRingDir, LoadKeyRingError, Reload, ReloadingKeyRing};
pub use keys::{AesKeyRing, InvalidKeyRing};
pub use part::{PartKey, sealed_part_len};
pub use seal::{OpenError, SealedVolume, open_volume, open_volume_range};
#[cfg(feature = "serde")]
pub use settings::{ArchiveSettings, KeyRingSettings, KeyRingSettingsError};
