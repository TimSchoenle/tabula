//! Encrypted ZIP64 volumes for the data-subject-request engine: writing, sealing and opening them.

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
