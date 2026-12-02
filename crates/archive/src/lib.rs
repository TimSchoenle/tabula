//! Encrypted ZIP64 volumes for the data-subject-request engine: writing, sealing and opening them.
//!
//! [`assemble`] turns a job's NDJSON parts into ZIP64 volumes with a manifest and a README built
//! from each section's description, and seals each volume with chunked AES-256-GCM under a
//! per-volume data key wrapped by a [`dsr_core::KeyProvider`]. [`open_volume`] and
//! [`open_volume_range`] authenticate as they decrypt. See `crates/dsr/README.md`.

mod assemble;
mod keys;
mod manifest;
pub mod metrics;
mod plan;
mod readme;
mod seal;
mod zip;

pub use assemble::{
    ArchiveConfig, ArchiveError, ArchiveJob, InvalidArchiveConfig, Terms, assemble,
    volume_file_name,
};
pub use keys::{AesKeyRing, InvalidKeyRing};
pub use seal::{OpenError, SealedVolume, open_volume, open_volume_range};
