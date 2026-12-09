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
    /// A blob is recorded in a store that is not configured, or a placement picked one.
    #[error("no blob store is configured with id {0:?}")]
    UnknownStore(String),
    /// The store cannot do what was asked, such as signing a URL with credentials it lacks.
    #[error("the blob store does not support this: {0}")]
    Unsupported(String),
    /// The placement policy has no store for the blob. Permanent for the job.
    #[error(transparent)]
    Unplaceable(#[from] crate::placement::Unplaceable),
}

/// Byte chunks fed to [`BlobStore::put_stream`] and produced by [`BlobStore::get_stream`].
pub type ByteStream = Pin<Box<dyn Stream<Item = std::io::Result<Bytes>> + Send>>;

/// Keys produced by [`BlobStore::list_before`].
pub type KeyStream = Pin<Box<dyn Stream<Item = std::io::Result<BlobKey>> + Send>>;

/// Keeps only bytes `start..end` of `body`, counting from its first byte.
///
/// The source is not polled again once `end` is reached, so a source that stays pending after
/// the range, or fails after it, does not hold up or fail a read that never needed those bytes.
pub fn slice_stream(body: ByteStream, start: u64, end: u64) -> ByteStream {
    use futures::StreamExt as _;

    if end <= start {
        return Box::pin(futures::stream::empty());
    }
    Box::pin(futures::stream::unfold(
        (body, 0u64, false),
        move |(mut body, mut offset, failed)| async move {
            loop {
                // Checked before polling, which is the whole point of this shape.
                if failed || offset >= end {
                    return None;
                }
                match body.next().await {
                    None => return None,
                    Some(Err(error)) => return Some((Err(error), (body, offset, true))),
                    Some(Ok(chunk)) => {
                        let len = u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                        let (from, to) = (offset, offset.saturating_add(len));
                        offset = to;
                        let lo = start.clamp(from, to) - from;
                        let hi = end.clamp(from, to) - from;
                        if hi > lo {
                            // Both bounds are within `0..=len`, which came from a `usize`.
                            let piece = chunk.slice(
                                usize::try_from(lo).unwrap_or(0)..usize::try_from(hi).unwrap_or(0),
                            );
                            return Some((Ok(piece), (body, offset, false)));
                        }
                    }
                }
            }
        },
    ))
}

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

    /// Opens bytes `start..end` of the blob under `key`; `end` past the blob's size is clamped
    /// to it, and an empty or inverted range yields an empty stream.
    ///
    /// The provided implementation reads and discards the bytes before `start`; a backend that
    /// can seek or ask for a range overrides it.
    ///
    /// # Errors
    /// Returns [`BlobError::NotFound`] when no blob exists under `key`.
    async fn get_range(
        &self,
        key: &BlobKey,
        start: u64,
        end: u64,
    ) -> Result<ByteStream, BlobError> {
        let body = self.get_stream(key).await?;
        Ok(slice_stream(body, start, end))
    }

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

    /// Deletes what writes that never finished left behind for longer than `max_age`, and
    /// returns how much it removed. Those leftovers can hold subject data, so the sweeper calls
    /// this on every pass. A store that leaves nothing behind keeps the default, which does
    /// nothing.
    ///
    /// # Errors
    /// The first failure, after the rest were still attempted.
    async fn sweep_temporaries(&self, max_age: std::time::Duration) -> Result<u64, BlobError> {
        let _ = max_age;
        Ok(0)
    }

    /// The store's [`PresignGet`] capability, or `None` when it cannot hand out signed URLs. A
    /// delivery that needs one checks at startup, so a misconfigured pairing is a config error.
    fn presigner(&self) -> Option<&dyn PresignGet> {
        None
    }
}

/// How long a presigned URL stays valid, and what else it is bound to.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PresignOptions {
    /// How long the URL can be used, from when it is signed.
    pub expires_in: std::time::Duration,
    /// Set only through [`with_download_name`](Self::with_download_name), which validates it.
    download_name: Option<String>,
}

/// Error returned for a download name that a `Content-Disposition` header cannot carry as is.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("download name {0:?} must be 1 to 255 of [A-Za-z0-9._-]")]
#[non_exhaustive]
pub struct InvalidDownloadName(pub String);

impl PresignOptions {
    /// A URL valid for `expires_in`.
    #[must_use]
    pub const fn new(expires_in: std::time::Duration) -> Self {
        Self {
            expires_in,
            download_name: None,
        }
    }

    /// Also binds the response's `Content-Disposition` to an attachment named `name`, so the
    /// browser saves the blob under it instead of the key's last segment. The name is limited to
    /// characters that need no quoting or encoding in the header.
    ///
    /// # Errors
    /// [`InvalidDownloadName`] for an empty name, one over 255 bytes, or one with any other
    /// character.
    pub fn with_download_name(mut self, name: &str) -> Result<Self, InvalidDownloadName> {
        let valid = (1..=255).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
        if !valid {
            return Err(InvalidDownloadName(name.to_owned()));
        }
        self.download_name = Some(name.to_owned());
        Ok(self)
    }

    /// The file name the response offers the blob under, as an attachment.
    #[must_use]
    pub fn download_name(&self) -> Option<&str> {
        self.download_name.as_deref()
    }

    /// The `Content-Disposition` value [`download_name`](Self::download_name) asks for.
    #[must_use]
    pub fn content_disposition(&self) -> Option<String> {
        self.download_name
            .as_ref()
            .map(|name| format!("attachment; filename=\"{name}\""))
    }
}

/// Optional capability of a [`BlobStore`]: a short-lived URL that lets anyone holding it read one
/// blob straight from the backend, without the store's credentials.
///
/// A URL cannot be made single-use: anyone who has it can read the blob until it expires, so keep
/// the lifetime to minutes and mint one per authorised download.
#[async_trait]
pub trait PresignGet: Send + Sync {
    /// A signed `GET` URL for the blob under `key`. Signing is local; whether the blob exists is
    /// not checked. The URL is a bearer credential for the blob, so it comes wrapped: expose it
    /// only to hand it to the subject (a redirect), never to a log.
    ///
    /// # Errors
    /// [`BlobError::Unsupported`] when the store's credentials cannot sign (some credential
    /// sources only sign requests, not URLs), [`BlobError::Backend`] when signing fails.
    async fn presign_get(
        &self,
        key: &BlobKey,
        options: PresignOptions,
    ) -> Result<secrecy::SecretString, BlobError>;
}

#[cfg(test)]
mod tests {
    use futures::{StreamExt as _, executor::block_on, stream};

    use super::*;

    #[test]
    fn a_download_name_becomes_an_attachment_and_is_kept_to_plain_characters() {
        let options = PresignOptions::new(std::time::Duration::from_secs(60))
            .with_download_name("acme-export-1-001.zip")
            .expect("plain name");
        assert_eq!(
            options.content_disposition().as_deref(),
            Some("attachment; filename=\"acme-export-1-001.zip\"")
        );
        let long = "a".repeat(256);
        for bad in [
            "",
            "a b.zip",
            "a\".zip",
            "a/b.zip",
            "ä.zip",
            "a\r\nx",
            long.as_str(),
        ] {
            assert!(
                PresignOptions::new(std::time::Duration::from_secs(60))
                    .with_download_name(bad)
                    .is_err(),
                "{bad:?} must be refused"
            );
        }
        assert_eq!(
            PresignOptions::new(std::time::Duration::from_secs(60)).content_disposition(),
            None
        );
    }

    fn chunks(parts: &[&'static [u8]]) -> ByteStream {
        let items: Vec<std::io::Result<Bytes>> =
            parts.iter().map(|p| Ok(Bytes::from_static(p))).collect();
        Box::pin(stream::iter(items))
    }

    fn collect(body: ByteStream) -> Vec<u8> {
        block_on(body.map(|c| c.expect("chunk").to_vec()).concat())
    }

    #[test]
    fn a_slice_cuts_across_chunk_boundaries_and_clamps_the_end() {
        let parts: &[&'static [u8]] = &[b"abc", b"defg", b"hi"];
        assert_eq!(collect(slice_stream(chunks(parts), 2, 5)), b"cde");
        assert_eq!(collect(slice_stream(chunks(parts), 0, 9)), b"abcdefghi");
        assert_eq!(collect(slice_stream(chunks(parts), 7, 100)), b"hi");
        assert_eq!(collect(slice_stream(chunks(parts), 9, 12)), b"");
        assert_eq!(collect(slice_stream(chunks(parts), 4, 4)), b"");
    }

    /// Pins the end of a slice whose source then stays pending: the slice must report its end
    /// instead of waiting forever on bytes past the range.
    #[test]
    fn a_slice_ends_even_if_the_source_then_stays_pending() {
        let pending: ByteStream =
            Box::pin(stream::iter(vec![Ok(Bytes::from_static(b"abcd"))]).chain(stream::pending()));
        assert_eq!(collect(slice_stream(pending, 1, 3)), b"bc");
    }

    /// Pins the early stop: once the range is served the source is not read further, so a
    /// failure after the range does not fail a read that never needed those bytes.
    #[test]
    fn a_slice_stops_reading_once_the_range_is_served() {
        let failing: ByteStream = Box::pin(stream::iter(vec![
            Ok(Bytes::from_static(b"abcd")),
            Err(std::io::Error::other("past the range")),
        ]));
        assert_eq!(collect(slice_stream(failing, 1, 3)), b"bc");
    }
}
