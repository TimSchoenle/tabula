//! [`MemoryBlobStore`].

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, MutexGuard};

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use futures::{StreamExt as _, stream};
use tabula_core::{BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, Clock, KeyStream};
use time::OffsetDateTime;

/// Each blob's bytes and when it was written, by key.
type Blobs = BTreeMap<String, (Bytes, OffsetDateTime)>;

/// Blobs in memory, with the [`BlobStore`] semantics of the filesystem store: a write appears
/// whole or not at all, and prefixes match whole key segments.
///
/// Thread-safe: share it behind an `Arc`.
#[derive(Default)]
pub struct MemoryBlobStore {
    blobs: Mutex<Blobs>,
    clock: Option<Arc<dyn Clock>>,
}

impl std::fmt::Debug for MemoryBlobStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryBlobStore").finish_non_exhaustive()
    }
}

impl MemoryBlobStore {
    /// An empty store that stamps writes with the system time.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// An empty store that stamps writes with `clock`, which [`BlobStore::list_before`]
    /// compares against its cutoff.
    #[must_use]
    pub fn with_clock(clock: Arc<dyn Clock>) -> Self {
        Self {
            blobs: Mutex::default(),
            clock: Some(clock),
        }
    }

    /// The keys held, in order.
    ///
    /// # Panics
    /// If a thread panicked while holding the store's lock.
    #[must_use]
    pub fn keys(&self) -> Vec<String> {
        self.blobs
            .lock()
            .expect("the memory blob store's lock is poisoned")
            .keys()
            .cloned()
            .collect()
    }

    fn now(&self) -> OffsetDateTime {
        self.clock
            .as_ref()
            .map_or_else(OffsetDateTime::now_utc, |clock| clock.now())
    }

    fn lock(&self) -> Result<MutexGuard<'_, Blobs>, BlobError> {
        self.blobs
            .lock()
            .map_err(|_| BlobError::Backend("the memory blob store's lock is poisoned".into()))
    }
}

/// Whether `key` lies under the key path `prefix`.
fn under(key: &str, prefix: &str) -> bool {
    key.strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('/'))
}

#[async_trait]
impl BlobStore for MemoryBlobStore {
    async fn put_stream(&self, key: &BlobKey, mut body: ByteStream) -> Result<BlobMeta, BlobError> {
        let mut buffer = BytesMut::new();
        while let Some(chunk) = body.next().await {
            buffer.extend_from_slice(&chunk?);
        }
        let bytes = buffer.freeze();
        let meta = BlobMeta::new(u64::try_from(bytes.len()).unwrap_or(u64::MAX));
        let now = self.now();
        self.lock()?.insert(key.as_str().to_owned(), (bytes, now));
        Ok(meta)
    }

    async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError> {
        let bytes = self
            .lock()?
            .get(key.as_str())
            .map(|(bytes, _)| bytes.clone())
            .ok_or_else(|| BlobError::NotFound(key.as_str().to_owned()))?;
        Ok(Box::pin(stream::iter([Ok(bytes)])))
    }

    async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
        Ok(self
            .lock()?
            .get(key.as_str())
            .map(|(bytes, _)| BlobMeta::new(u64::try_from(bytes.len()).unwrap_or(u64::MAX))))
    }

    async fn delete(&self, key: &BlobKey) -> Result<(), BlobError> {
        self.lock()?.remove(key.as_str());
        Ok(())
    }

    async fn list_before(
        &self,
        prefix: &BlobKey,
        cutoff: OffsetDateTime,
    ) -> Result<KeyStream, BlobError> {
        let keys: Vec<std::io::Result<BlobKey>> = self
            .lock()?
            .iter()
            .filter(|(key, (_, written))| under(key, prefix.as_str()) && *written < cutoff)
            .map(|(key, _)| BlobKey::new(key.clone()).map_err(std::io::Error::other))
            .collect();
        Ok(Box::pin(stream::iter(keys)))
    }

    async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
        let mut blobs = self.lock()?;
        let before = blobs.len();
        blobs.retain(|key, _| !under(key, prefix.as_str()));
        Ok(u64::try_from(before - blobs.len()).unwrap_or(u64::MAX))
    }
}
