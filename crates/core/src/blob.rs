//! Blob storage contract and the key rules every implementation enforces.

use std::fmt;
use std::pin::Pin;

use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

/// Error returned for a blob key the store will not accept.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid blob key {0:?}: see BlobKey for the allowed characters and lengths")]
#[non_exhaustive]
pub struct InvalidBlobKey(pub String);

/// Longest accepted segment, in bytes.
const MAX_SEGMENT: usize = 128;
/// Longest accepted key, in bytes.
const MAX_KEY: usize = 1024;

/// A validated, relative, slash-separated key naming a blob.
///
/// Keys are lowercase, so two keys cannot differ only by case on a case-insensitive file system
/// or object store.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BlobKey(String);

impl BlobKey {
    /// Validates a key.
    ///
    /// # Errors
    /// Returns [`InvalidBlobKey`] for an empty or overlong key or segment, a character outside
    /// `[a-z0-9._-]`, a segment that starts or ends with `.`, or a segment named like a Windows
    /// device (`con`, `nul`, `com1` and so on).
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidBlobKey> {
        let value = value.into();
        let valid =
            !value.is_empty() && value.len() <= MAX_KEY && value.split('/').all(valid_segment);
        if valid {
            Ok(Self(value))
        } else {
            Err(InvalidBlobKey(value))
        }
    }

    /// Returns the key text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for BlobKey {
    type Error = InvalidBlobKey;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<BlobKey> for String {
    fn from(value: BlobKey) -> Self {
        value.0
    }
}

/// Whether one `/`-separated segment is acceptable.
fn valid_segment(segment: &str) -> bool {
    let bytes = segment.as_bytes();
    let charset = bytes
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'.' | b'_' | b'-'));
    let stem = segment.split('.').next().unwrap_or_default();
    charset
        && !segment.is_empty()
        && segment.len() <= MAX_SEGMENT
        && !segment.starts_with('.')
        && !segment.ends_with('.')
        && !is_windows_device(stem)
}

/// Windows device names reserved in every directory, with or without an extension.
pub(crate) fn is_windows_device(stem: &str) -> bool {
    match stem {
        "con" | "prn" | "aux" | "nul" => true,
        _ => {
            stem.len() == 4
                && (stem.starts_with("com") || stem.starts_with("lpt"))
                && stem.as_bytes()[3].is_ascii_digit()
        }
    }
}

impl fmt::Display for BlobKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Failure of a blob operation.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum BlobError {
    /// The key was rejected.
    #[error(transparent)]
    Key(#[from] InvalidBlobKey),
    /// No blob exists under the key.
    #[error("no blob under key {0:?}")]
    NotFound(String),
    /// The underlying storage failed, or the input stream failed.
    #[error("blob I/O failed: {0}")]
    Io(#[from] std::io::Error),
    /// A non-filesystem backend failed with its own error type.
    #[error("blob backend failed: {0}")]
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

/// Byte chunks fed to [`BlobStore::put_stream`] and produced by [`BlobStore::get_stream`].
pub type ByteStream = Pin<Box<dyn Stream<Item = std::io::Result<Bytes>> + Send>>;

/// Keys produced by [`BlobStore::list_before`].
pub type KeyStream = Pin<Box<dyn Stream<Item = std::io::Result<BlobKey>> + Send>>;

/// Metadata of a stored blob.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct BlobMeta {
    /// Size in bytes.
    pub bytes: u64,
}

impl BlobMeta {
    /// Metadata of a blob of `bytes` bytes.
    #[must_use]
    pub const fn new(bytes: u64) -> Self {
        Self { bytes }
    }
}

/// Stores large immutable objects addressed by [`BlobKey`].
///
/// # Errors
/// Every method returns [`BlobError::Io`] or [`BlobError::Backend`] when storage fails, and
/// [`BlobError::Io`] with `PermissionDenied` when the key would leave the store.
#[async_trait]
pub trait BlobStore: Send + Sync {
    /// Writes the stream under `key`. The blob appears only when the whole stream succeeded, and
    /// a failed write leaves no partial blob behind. An existing blob is replaced. The stream is
    /// consumed, so a caller that retries must supply a fresh one.
    ///
    /// # Errors
    /// [`BlobError::Io`] carries the stream's own error when the body fails.
    async fn put_stream(&self, key: &BlobKey, body: ByteStream) -> Result<BlobMeta, BlobError>;

    /// Opens the blob under `key` for reading.
    ///
    /// # Errors
    /// Returns [`BlobError::NotFound`] when no blob exists under `key`.
    async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError>;

    /// Reads a blob's metadata, or `None` when no blob exists under `key`.
    async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError>;

    /// Deletes the blob under `key`. Deleting a missing blob succeeds.
    async fn delete(&self, key: &BlobKey) -> Result<(), BlobError>;

    /// Lists the blobs under `prefix` last written before `cutoff`, in no particular order.
    async fn list_before(
        &self,
        prefix: &BlobKey,
        cutoff: OffsetDateTime,
    ) -> Result<KeyStream, BlobError>;

    /// Deletes every blob whose key starts with `prefix` and returns how many were removed.
    /// The prefix is a key path: `jobs/abc` matches `jobs/abc/x` but not `jobs/abcd`.
    ///
    /// # Errors
    /// The first failure, after every other blob under the prefix was still attempted; a retry
    /// deletes what is left.
    async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError>;
}
