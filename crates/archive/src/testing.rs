//! Helpers for fuzzing and testing the volume reader, behind the `testing` feature.
//!
//! A host's volumes come from [`crate::assemble`], which also wraps their data keys; these
//! write the sealed bytes alone, so a test can control their plaintext exactly.

use std::io;

use secrecy::SecretSlice;
use tabula_core::ArtifactId;

use crate::seal::Sealer;

/// Which layout [`seal_volume`] writes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeFormat {
    /// Format 1, which [`crate::assemble`] writes.
    V1,
    /// The layout before the header existed, which the reader still opens.
    Unversioned,
}

/// Seals `pieces`, fed to the sealer in that order and size, as volume `volume` of `artifact`
/// under `data_key`, and returns the bytes to store.
///
/// # Errors
/// [`io::ErrorKind::InvalidInput`] when `data_key` is not 32 bytes; another error when a chunk
/// cannot be sealed.
pub fn seal_volume<'a>(
    data_key: &SecretSlice<u8>,
    artifact: ArtifactId,
    volume: u32,
    format: VolumeFormat,
    pieces: impl IntoIterator<Item = &'a [u8]>,
) -> io::Result<Vec<u8>> {
    let sealer = match format {
        VolumeFormat::V1 => Sealer::new(data_key, artifact, volume),
        VolumeFormat::Unversioned => Sealer::unversioned(data_key, artifact, volume),
    };
    let mut sealer = sealer
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a data key is 32 bytes"))?;
    let mut out = Vec::new();
    for piece in pieces {
        sealer.push(piece, &mut out)?;
    }
    sealer.finish(&mut out)?;
    Ok(out)
}
