//! Spreading one store's keys over many key prefixes.

use std::sync::Arc;

use async_trait::async_trait;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use time::OffsetDateTime;

use crate::blob::{
    BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, KeyStream, PresignGet, PresignOptions,
};

/// How many prefixes keys are spread over: one per value of a byte, written as two hex digits.
const BUCKETS: u16 = 256;

/// A [`BlobStore`] that puts every key under a two-hex-digit prefix derived from it, so
/// `jobs/<job>/parts/x` is stored as `3f/jobs/<job>/parts/x`.
///
/// Object stores such as S3 scale their request rate per key prefix, and every blob the engine
/// writes starts with `jobs/`, so a busy deployment hits one prefix's ceiling. Fan-out spreads
/// the keys over 256 prefixes.
///
/// The prefix is a hash of the key's first two segments (`jobs/<job>`), so every blob of a job
/// shares one prefix, and deleting a job's prefix stays one delete in the wrapped store. Callers
/// see only the keys they wrote: rows record `jobs/...`, and listing and deleting by prefix work
/// unchanged. A prefix of one segment (`jobs`, as the orphan pass lists) visits all 256.
///
/// The hash is FNV-1a, fixed here and never to change: a blob's location depends on it, and a
/// different hash would hide every blob written before. For the same reason, turn fan-out on only
/// for a store that is empty, or give the fanned-out store a new [`crate::StoreId`] over a new
/// prefix and keep the old one configured for the blobs it still holds.
#[derive(Clone)]
pub struct KeyFanout {
    inner: Arc<dyn BlobStore>,
}

impl KeyFanout {
    /// Fans out the keys of `inner`.
    #[must_use]
    pub fn new(inner: Arc<dyn BlobStore>) -> Self {
        Self { inner }
    }

    /// The prefix, two lowercase hex digits, that `key` is stored under.
    #[must_use]
    pub fn bucket(key: &str) -> String {
        let head = match key.match_indices('/').nth(1) {
            Some((end, _)) => &key[..end],
            None => key,
        };
        format!("{:02x}", fnv1a(head.as_bytes()) & 0xff)
    }

    /// `key` under its prefix.
    fn stored(key: &BlobKey) -> Result<BlobKey, BlobError> {
        Ok(BlobKey::new(format!(
            "{}/{}",
            Self::bucket(key.as_str()),
            key.as_str()
        ))?)
    }

    /// Every stored prefix a caller's `prefix` covers: its own, or all 256 for a one-segment
    /// prefix, whose keys can hash anywhere.
    fn stored_prefixes(prefix: &BlobKey) -> Result<Vec<BlobKey>, BlobError> {
        if prefix.as_str().contains('/') {
            return Ok(vec![Self::stored(prefix)?]);
        }
        (0..BUCKETS)
            .map(|bucket| Ok(BlobKey::new(format!("{bucket:02x}/{}", prefix.as_str()))?))
            .collect()
    }
}

impl std::fmt::Debug for KeyFanout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("KeyFanout").finish_non_exhaustive()
    }
}

/// 64-bit FNV-1a: stable across releases and platforms, unlike the standard library's hasher.
fn fnv1a(bytes: &[u8]) -> u64 {
    const OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const PRIME: u64 = 0x0000_0100_0000_01b3;
    bytes.iter().fold(OFFSET, |hash, byte| {
        (hash ^ u64::from(*byte)).wrapping_mul(PRIME)
    })
}

/// `key` without the prefix the store put it under; `None` for a key outside any prefix.
fn caller_key(key: &BlobKey) -> Option<BlobKey> {
    let (bucket, rest) = key.as_str().split_once('/')?;
    let is_bucket = bucket.len() == 2
        && bucket
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    if is_bucket {
        BlobKey::new(rest).ok()
    } else {
        None
    }
}

#[async_trait]
impl BlobStore for KeyFanout {
    async fn put_stream(&self, key: &BlobKey, body: ByteStream) -> Result<BlobMeta, BlobError> {
        self.inner.put_stream(&Self::stored(key)?, body).await
    }

    async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError> {
        // A missing blob is reported under the caller's key, not the stored one.
        match self.inner.get_stream(&Self::stored(key)?).await {
            Err(BlobError::NotFound(_)) => Err(BlobError::NotFound(key.as_str().to_owned())),
            other => other,
        }
    }

    async fn get_range(
        &self,
        key: &BlobKey,
        start: u64,
        end: u64,
    ) -> Result<ByteStream, BlobError> {
        match self.inner.get_range(&Self::stored(key)?, start, end).await {
            Err(BlobError::NotFound(_)) => Err(BlobError::NotFound(key.as_str().to_owned())),
            other => other,
        }
    }

    async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
        self.inner.head(&Self::stored(key)?).await
    }

    async fn delete(&self, key: &BlobKey) -> Result<(), BlobError> {
        self.inner.delete(&Self::stored(key)?).await
    }

    async fn list_before(
        &self,
        prefix: &BlobKey,
        cutoff: OffsetDateTime,
    ) -> Result<KeyStream, BlobError> {
        let prefixes = Self::stored_prefixes(prefix)?;
        let inner = Arc::clone(&self.inner);
        // One listing at a time, opened only when the one before is drained.
        let keys = stream::iter(prefixes)
            .then(move |stored| {
                let inner = Arc::clone(&inner);
                async move {
                    inner
                        .list_before(&stored, cutoff)
                        .await
                        .map_err(std::io::Error::other)
                }
            })
            .try_flatten()
            .try_filter_map(|key| async move { Ok(caller_key(&key)) });
        Ok(Box::pin(keys))
    }

    async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
        let mut removed = 0u64;
        let mut first_error = None;
        for stored in Self::stored_prefixes(prefix)? {
            match self.inner.delete_prefix(&stored).await {
                Ok(count) => removed = removed.saturating_add(count),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(removed), Err)
    }

    async fn sweep_temporaries(&self, max_age: std::time::Duration) -> Result<u64, BlobError> {
        self.inner.sweep_temporaries(max_age).await
    }

    fn presigner(&self) -> Option<&dyn PresignGet> {
        self.inner.presigner().map(|_| self as &dyn PresignGet)
    }
}

#[async_trait]
impl PresignGet for KeyFanout {
    async fn presign_get(
        &self,
        key: &BlobKey,
        options: PresignOptions,
    ) -> Result<secrecy::SecretString, BlobError> {
        let signer = self
            .inner
            .presigner()
            .ok_or_else(|| BlobError::Unsupported("the wrapped store cannot presign".into()))?;
        signer.presign_get(&Self::stored(key)?, options).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Pins the hash: changing it would hide every blob already written under fan-out.
    #[test]
    fn buckets_are_stable_and_shared_by_a_job() {
        assert_eq!(fnv1a(b""), 0xcbf2_9ce4_8422_2325);
        assert_eq!(fnv1a(b"a"), 0xaf63_dc4c_8601_ec8c);
        let job = "jobs/0193a5b8-0000-7000-8000-000000000001";
        let bucket = KeyFanout::bucket(job);
        assert_eq!(bucket, format!("{:02x}", fnv1a(job.as_bytes()) & 0xff));
        assert_eq!(KeyFanout::bucket(&format!("{job}/parts/a.ndjson")), bucket);
        assert_eq!(KeyFanout::bucket(&format!("{job}/x/y/z")), bucket);
        assert_eq!(
            KeyFanout::bucket("ledger"),
            format!("{:02x}", fnv1a(b"ledger") & 0xff)
        );
    }

    #[test]
    fn job_ids_spread_over_every_bucket() {
        let mut seen = std::collections::BTreeSet::new();
        for n in 0..10_000u32 {
            seen.insert(KeyFanout::bucket(&format!("jobs/{n:08x}/part")));
        }
        assert_eq!(seen.len(), usize::from(BUCKETS));
    }

    #[test]
    fn listed_keys_lose_only_a_bucket_prefix() {
        let key = |s: &str| BlobKey::new(s).expect("key");
        assert_eq!(
            caller_key(&key("3f/jobs/a/b")).map(String::from),
            Some("jobs/a/b".to_owned())
        );
        assert_eq!(caller_key(&key("jobs/a/b")), None);
        assert_eq!(caller_key(&key("3g/jobs/a")), None);
        assert_eq!(caller_key(&key("3f")), None);
    }
}
