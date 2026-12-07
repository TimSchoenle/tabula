//! Blob store over any [`ObjectStore`]: S3-compatible servers, Google Cloud Storage and Azure
//! Blob Storage with their features, and `object_store`'s in-memory store always. Multipart
//! uploads are aborted on failure, reads can be ranged, and deletes are batched.
//!
//! Keys pass the same [`BlobKey`] rules as the filesystem store, then sit under an optional
//! prefix in one bucket or container. Nothing here relies on a provider extension: any backend
//! with put, multipart upload, ranged and conditional get, listing and delete works.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use object_store::path::Path;
#[cfg(feature = "signer")]
use object_store::signer::Signer;
use object_store::{
    GetOptions, GetRange, ObjectStore, ObjectStoreExt as _, PutPayload, WriteMultipart,
};
#[cfg(feature = "signer")]
use secrecy::SecretString;
use tabula_core::{BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, KeyStream, slice_stream};
#[cfg(feature = "signer")]
use tabula_core::{PresignGet, PresignOptions};
use time::OffsetDateTime;

/// Bytes buffered before an upload turns multipart, and the size of each part after that. S3
/// refuses parts under 5 MiB other than the last.
const PART_BYTES: usize = 8 * 1024 * 1024;
/// Ranged reads retried when the object is replaced between measuring and reading it.
const RANGE_ATTEMPTS: usize = 3;
/// Parts uploaded at once by one write.
///
/// One write holds up to this many parts in flight plus one filling, so this bounds its memory
/// at `(PART_CONCURRENCY + 1) * PART_BYTES`, per concurrent task of the host.
const PART_CONCURRENCY: usize = 2;
// At 4 parts in flight, four concurrent tasks held ~160 MiB of upload buffers, a third of the
// privacy service's 512 MiB limit.
const _: () = assert!((PART_CONCURRENCY + 1) * PART_BYTES <= 24 * 1024 * 1024);

/// Blob store that keeps each key as an object in one bucket or container of an
/// [`ObjectStore`].
///
/// Build one with [`ObjectBlobStore::s3`], [`ObjectBlobStore::gcs`] or [`ObjectBlobStore::azure`]
/// (behind the features of the same names), or wrap any client with [`ObjectBlobStore::new`].
#[derive(Clone)]
pub struct ObjectBlobStore {
    client: Arc<dyn ObjectStore>,
    #[cfg(feature = "signer")]
    signer: Option<Arc<dyn Signer>>,
    prefix: Option<BlobKey>,
}

/// The client and signer are left out: a client's own `Debug` can print its credentials (the
/// Azure client prints the account key).
impl std::fmt::Debug for ObjectBlobStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut out = f.debug_struct("ObjectBlobStore");
        out.field("prefix", &self.prefix);
        #[cfg(feature = "signer")]
        out.field("presigns", &self.signer.is_some());
        out.finish_non_exhaustive()
    }
}

pub(crate) fn backend(error: object_store::Error) -> BlobError {
    BlobError::Backend(Box::new(error))
}

fn not_found(key: &BlobKey, error: object_store::Error) -> BlobError {
    match error {
        object_store::Error::NotFound { .. } => BlobError::NotFound(key.as_str().to_owned()),
        other => backend(other),
    }
}

impl ObjectBlobStore {
    /// A store over `client`, with every key under `prefix` when one is given, so one bucket can
    /// hold several stores. Their prefixes must not nest (`a` and `a/b`): a store under `a` would
    /// see, overwrite and sweep the other's blobs as its own, under keys starting `b/`. Without [`ObjectBlobStore::with_signer`] it cannot presign URLs.
    #[must_use]
    pub fn new(client: Arc<dyn ObjectStore>, prefix: Option<BlobKey>) -> Self {
        Self {
            client,
            #[cfg(feature = "signer")]
            signer: None,
            prefix,
        }
    }

    /// The same store, presigning URLs with `signer`, which must sign for the same bucket as
    /// the client.
    #[cfg(feature = "signer")]
    #[must_use]
    pub fn with_signer(mut self, signer: Arc<dyn Signer>) -> Self {
        self.signer = Some(signer);
        self
    }

    /// A store over a client that also signs URLs, as the S3, GCS and Azure clients do.
    #[cfg(any(feature = "s3", feature = "gcs", feature = "azure"))]
    pub(crate) fn signing<C: ObjectStore + Signer>(client: C, prefix: Option<BlobKey>) -> Self {
        let client = Arc::new(client);
        Self {
            client: Arc::<C>::clone(&client),
            signer: Some(client),
            prefix,
        }
    }

    fn path(&self, key: &BlobKey) -> Result<Path, BlobError> {
        let full = match &self.prefix {
            Some(prefix) => format!("{prefix}/{key}"),
            None => key.as_str().to_owned(),
        };
        // A validated key is always a valid object path; this only guards that assumption.
        Path::parse(full).map_err(|e| BlobError::Backend(Box::new(e)))
    }

    /// The key an object path is stored under, or `None` for an object this store did not write.
    fn key_of(prefix: Option<&BlobKey>, path: &Path) -> Option<BlobKey> {
        let text = path.as_ref();
        let relative = match prefix {
            Some(prefix) => text.strip_prefix(prefix.as_str())?.strip_prefix('/')?,
            None => text,
        };
        BlobKey::new(relative).ok()
    }

    async fn read(&self, key: &BlobKey, range: Option<GetRange>) -> Result<ByteStream, BlobError> {
        let path = self.path(key)?;
        let options = GetOptions {
            range,
            ..GetOptions::default()
        };
        let result = self
            .client
            .get_opts(&path, options)
            .await
            .map_err(|e| not_found(key, e))?;
        Ok(body_of(result))
    }
}

fn body_of(result: object_store::GetResult) -> ByteStream {
    Box::pin(
        result
            .into_stream()
            .map_err(|e| std::io::Error::other(Box::new(e))),
    )
}

/// Aborts an unfinished multipart upload when dropped, so a write cancelled mid-stream leaves no
/// parts, which hold subject data, in the bucket.
struct UploadGuard(Option<WriteMultipart>);

impl Drop for UploadGuard {
    fn drop(&mut self) {
        let Some(upload) = self.0.take() else {
            return;
        };
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(error) = upload.abort().await {
                    tracing_abort_failed(&error);
                }
            });
        }
    }
}

/// The engine has no logger of its own, so a failed abort is printed for the operator; the
/// bucket's `AbortIncompleteMultipartUpload` lifecycle rule is the backstop.
fn tracing_abort_failed(error: &object_store::Error) {
    eprintln!("tabula-blob: aborting a multipart upload failed: {error}");
}

/// Hands `chunk` to the upload at most a part at a time, waiting for capacity before each, so
/// a large chunk cannot start more parts than the concurrency allows. Slicing `Bytes` copies
/// nothing.
async fn put_parts(writer: &mut WriteMultipart, mut chunk: Bytes) -> Result<(), BlobError> {
    while !chunk.is_empty() {
        let piece = chunk.split_to(chunk.len().min(PART_BYTES));
        writer
            .wait_for_capacity(PART_CONCURRENCY)
            .await
            .map_err(backend)?;
        writer.put(piece);
    }
    Ok(())
}

/// Completes the upload if the write succeeded, aborts it otherwise.
///
/// Detached and awaited: dropping the returned future (a lost lease, a timeout) must not cancel
/// the completion or the abort halfway and strand the uploaded parts, which hold subject data.
async fn settle(writer: WriteMultipart, outcome: Result<(), BlobError>) -> Result<(), BlobError> {
    tokio::spawn(async move {
        // `finish` submits the buffered tail as one more part before it waits, so a slot is
        // freed first to keep the parts in flight within the budget.
        let mut writer = writer;
        let outcome = match outcome {
            Ok(()) => writer
                .wait_for_capacity(PART_CONCURRENCY - 1)
                .await
                .map_err(backend),
            failed => failed,
        };
        match outcome {
            Ok(()) => writer.finish().await.map(|_| ()).map_err(backend),
            Err(error) => {
                // The write error wins; a failed abort is left to the lifecycle rule.
                if let Err(abort) = writer.abort().await {
                    tracing_abort_failed(&abort);
                }
                Err(error)
            }
        }
    })
    .await
    .map_err(|e| BlobError::Io(std::io::Error::other(e)))?
}

#[async_trait]
impl BlobStore for ObjectBlobStore {
    async fn put_stream(&self, key: &BlobKey, mut body: ByteStream) -> Result<BlobMeta, BlobError> {
        let path = self.path(key)?;
        // Held as the chunks arrived, never copied: one chunk can be larger than a part.
        let mut first: Vec<Bytes> = Vec::new();
        let mut buffered = 0usize;
        let mut total = 0u64;
        // A blob that fits one part is a single `PutObject`, which is atomic and leaves nothing
        // behind when the stream fails first.
        while buffered < PART_BYTES {
            let Some(chunk) = body.next().await else {
                self.client
                    .put(&path, first.into_iter().collect::<PutPayload>())
                    .await
                    .map_err(backend)?;
                return Ok(BlobMeta::new(total));
            };
            let chunk = chunk?;
            total += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
            buffered += chunk.len();
            first.push(chunk);
        }
        let upload = self.client.put_multipart(&path).await.map_err(backend)?;
        let mut guard = UploadGuard(Some(WriteMultipart::new_with_chunk_size(
            upload, PART_BYTES,
        )));
        let outcome: Result<(), BlobError> = async {
            let writer = guard.0.as_mut().ok_or_else(|| {
                BlobError::Io(std::io::Error::other("multipart upload already finished"))
            })?;
            for chunk in first {
                put_parts(writer, chunk).await?;
            }
            while let Some(chunk) = body.next().await {
                let chunk: Bytes = chunk?;
                total += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                put_parts(writer, chunk).await?;
            }
            Ok(())
        }
        .await;
        let writer = guard.0.take().ok_or_else(|| {
            BlobError::Io(std::io::Error::other("multipart upload already finished"))
        })?;
        settle(writer, outcome).await?;
        Ok(BlobMeta::new(total))
    }

    async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError> {
        self.read(key, None).await
    }

    async fn get_range(
        &self,
        key: &BlobKey,
        start: u64,
        end: u64,
    ) -> Result<ByteStream, BlobError> {
        let path = self.path(key)?;
        // Clamped against the size first: S3 answers a range past the end with 416, and the
        // contract is a short or empty stream. The GET is bound to the revision the size came
        // from, so a replacement in between cannot hand back a range clamped to the old size.
        for _ in 0..RANGE_ATTEMPTS {
            let meta = match self.client.head(&path).await {
                Ok(meta) => meta,
                Err(object_store::Error::NotFound { .. }) => {
                    return Err(BlobError::NotFound(key.as_str().to_owned()));
                }
                Err(other) => return Err(backend(other)),
            };
            // Without an entity tag the bounds cannot be tied to a revision: read once and cut
            // the range from that one revision instead.
            let Some(e_tag) = meta.e_tag else {
                return Ok(slice_stream(self.read(key, None).await?, start, end));
            };
            let end = end.min(meta.size);
            if end <= start {
                return Ok(Box::pin(stream::empty()));
            }
            let options = GetOptions {
                range: Some(GetRange::Bounded(start..end)),
                if_match: Some(e_tag),
                ..GetOptions::default()
            };
            match self.client.get_opts(&path, options).await {
                Ok(result) => return Ok(body_of(result)),
                // Replaced between the two requests: measure the new revision.
                Err(object_store::Error::Precondition { .. }) => {}
                Err(other) => return Err(not_found(key, other)),
            }
        }
        Err(BlobError::Io(std::io::Error::other(
            "the object kept changing during a ranged read",
        )))
    }

    async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
        match self.client.head(&self.path(key)?).await {
            Ok(meta) => Ok(Some(BlobMeta::new(meta.size))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(other) => Err(backend(other)),
        }
    }

    async fn delete(&self, key: &BlobKey) -> Result<(), BlobError> {
        match self.client.delete(&self.path(key)?).await {
            Ok(()) | Err(object_store::Error::NotFound { .. }) => Ok(()),
            Err(other) => Err(backend(other)),
        }
    }

    async fn list_before(
        &self,
        prefix: &BlobKey,
        cutoff: OffsetDateTime,
    ) -> Result<KeyStream, BlobError> {
        let path = self.path(prefix)?;
        let own = self.prefix.clone();
        let cutoff = cutoff.unix_timestamp_nanos();
        let keys = self.client.list(Some(&path)).filter_map(move |meta| {
            let item = match meta {
                Ok(meta) => {
                    let written = i128::from(meta.last_modified.timestamp()) * 1_000_000_000
                        + i128::from(meta.last_modified.timestamp_subsec_nanos());
                    (written < cutoff)
                        .then(|| Self::key_of(own.as_ref(), &meta.location))
                        .flatten()
                        .map(Ok)
                }
                Err(error) => Some(Err(std::io::Error::other(Box::new(error)))),
            };
            futures::future::ready(item)
        });
        let boxed: KeyStream = Box::pin(keys);
        Ok(boxed)
    }

    #[cfg(feature = "signer")]
    fn presigner(&self) -> Option<&dyn tabula_core::PresignGet> {
        self.signer
            .is_some()
            .then_some(self as &dyn tabula_core::PresignGet)
    }

    async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
        let path = self.path(prefix)?;
        // A listing under `a/b` is `a/b/…` only; a blob stored at `a/b` itself is the other half
        // of the key-path contract.
        // A failed check is returned first, after the blobs under the prefix were still attempted.
        let (exact, head_error) = match self.client.head(&path).await {
            Ok(_) => (Some(path.clone()), None),
            Err(object_store::Error::NotFound { .. }) => (None, None),
            Err(other) => (None, Some(other)),
        };
        // A listing error is kept aside and ends the listing, instead of reaching the delete
        // stream, which would drop the keys already batched with it; those are still deleted,
        // and the error is returned after them.
        let listing_error = Arc::new(std::sync::Mutex::new(None));
        let failed = Arc::clone(&listing_error);
        let listed = self
            .client
            .list(Some(&path))
            .scan((), move |(), meta| {
                futures::future::ready(match meta {
                    Ok(meta) => Some(Ok(meta.location)),
                    Err(error) => {
                        if let Ok(mut slot) = failed.lock() {
                            slot.get_or_insert(error);
                        }
                        None
                    }
                })
            })
            .boxed();
        let targets = stream::iter(exact.map(Ok)).chain(listed).boxed();
        // Paginated by the listing and sent in `DeleteObjects` batches of up to a thousand.
        let mut results = self.client.delete_stream(targets);
        let mut removed = 0u64;
        let mut first_error = None;
        while let Some(result) = results.next().await {
            match result {
                Ok(_) => removed += 1,
                Err(object_store::Error::NotFound { .. }) => {}
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        drop(results);
        let listing_error = listing_error.lock().ok().and_then(|mut slot| slot.take());
        match head_error.or(first_error).or(listing_error) {
            Some(error) => Err(backend(error)),
            None => Ok(removed),
        }
    }
}

#[cfg(feature = "signer")]
#[async_trait]
impl PresignGet for ObjectBlobStore {
    async fn presign_get(
        &self,
        key: &BlobKey,
        options: PresignOptions,
    ) -> Result<SecretString, BlobError> {
        let signer = self.signer.as_ref().ok_or_else(|| {
            BlobError::Unsupported("this object store was built without a URL signer".to_owned())
        })?;
        let path = self.path(key)?;
        let method = object_store::signer::Method::GET;
        let url = match options.content_disposition() {
            Some(disposition) => {
                let opts = object_store::signer::SignedUrlOptions::new()
                    .with_query([("response-content-disposition", disposition)]);
                match signer
                    .signed_url_opts(method.clone(), &path, options.expires_in, &opts)
                    .await
                {
                    // A signer that cannot bind the override (Azure's SAS signer here) signs
                    // without it: the download keeps the key's own name.
                    Err(object_store::Error::NotSupported { .. }) => {
                        signer.signed_url(method, &path, options.expires_in).await
                    }
                    other => other,
                }
            }
            None => signer.signed_url(method, &path, options.expires_in).await,
        };
        let url = url.map_err(|error| match error {
            object_store::Error::NotSupported { source } => {
                BlobError::Unsupported(source.to_string())
            }
            other => backend(other),
        })?;
        Ok(SecretString::from(String::from(url)))
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicBool, Ordering};

    use object_store::{MultipartUpload, PutResult, UploadPart};
    use tokio::sync::Notify;

    use super::*;

    /// An upload whose `complete` and `abort` wait for `release`, and record that they finished.
    #[derive(Debug, Default)]
    struct Gated {
        entered: Notify,
        release: Notify,
        completed: AtomicBool,
        aborted: AtomicBool,
    }

    #[derive(Debug)]
    struct GatedUpload(Arc<Gated>);

    #[async_trait]
    impl MultipartUpload for GatedUpload {
        fn put_part(&mut self, _data: PutPayload) -> UploadPart {
            Box::pin(async { Ok(()) })
        }

        async fn complete(&mut self) -> object_store::Result<PutResult> {
            self.0.entered.notify_one();
            self.0.release.notified().await;
            self.0.completed.store(true, Ordering::SeqCst);
            Ok(PutResult {
                e_tag: None,
                version: None,
                extensions: object_store::Extensions::default(),
            })
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            self.0.entered.notify_one();
            self.0.release.notified().await;
            self.0.aborted.store(true, Ordering::SeqCst);
            Ok(())
        }
    }

    /// Drops `settle` while the upload is inside `complete` or `abort`, then lets it finish.
    async fn settle_dropped_midway(outcome: Result<(), BlobError>) -> Arc<Gated> {
        let gated = Arc::new(Gated::default());
        let writer = WriteMultipart::new(Box::new(GatedUpload(Arc::clone(&gated))));
        let caller = tokio::spawn(settle(writer, outcome));
        gated.entered.notified().await;
        caller.abort();
        assert!(caller.await.is_err_and(|e| e.is_cancelled()));
        gated.release.notify_one();
        for _ in 0..100 {
            if gated.completed.load(Ordering::SeqCst) || gated.aborted.load(Ordering::SeqCst) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        gated
    }

    /// Pins a completion cancelled halfway: dropping `put_stream` (a lost lease, a timeout) while
    /// it awaited `finish` cancelled the request, and the uploaded parts stayed in the bucket.
    #[tokio::test]
    async fn a_dropped_write_still_completes_its_upload() {
        let gated = settle_dropped_midway(Ok(())).await;
        assert!(
            gated.completed.load(Ordering::SeqCst),
            "the completion was cancelled"
        );
    }

    /// Pins an abort cancelled halfway: dropping `put_stream` while it awaited `abort` after a
    /// failed write left the uploaded parts, which hold subject data, in the bucket.
    #[tokio::test]
    async fn a_dropped_failed_write_still_aborts_its_upload() {
        let gated = settle_dropped_midway(Err(BlobError::Io(std::io::Error::other("cut")))).await;
        assert!(
            gated.aborted.load(Ordering::SeqCst),
            "the abort was cancelled"
        );
    }

    /// An upload that counts the parts in flight at once.
    #[derive(Debug, Default)]
    struct Counted {
        in_flight: std::sync::atomic::AtomicUsize,
        peak: std::sync::atomic::AtomicUsize,
        parts: std::sync::atomic::AtomicUsize,
    }

    #[derive(Debug)]
    struct CountedUpload(Arc<Counted>);

    #[async_trait]
    impl MultipartUpload for CountedUpload {
        fn put_part(&mut self, _data: PutPayload) -> UploadPart {
            let counted = Arc::clone(&self.0);
            Box::pin(async move {
                let now = counted.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
                counted.peak.fetch_max(now, Ordering::SeqCst);
                counted.parts.fetch_add(1, Ordering::SeqCst);
                tokio::time::sleep(std::time::Duration::from_millis(20)).await;
                counted.in_flight.fetch_sub(1, Ordering::SeqCst);
                Ok(())
            })
        }

        async fn complete(&mut self) -> object_store::Result<PutResult> {
            Ok(PutResult {
                e_tag: None,
                version: None,
                extensions: object_store::Extensions::default(),
            })
        }

        async fn abort(&mut self) -> object_store::Result<()> {
            Ok(())
        }
    }

    /// Pins one chunk larger than several parts: it used to start all its parts at once, past
    /// the concurrency the buffer budget assumes.
    #[tokio::test]
    async fn a_large_chunk_starts_no_more_parts_than_the_concurrency() {
        let counted = Arc::new(Counted::default());
        let mut writer = WriteMultipart::new_with_chunk_size(
            Box::new(CountedUpload(Arc::clone(&counted))),
            PART_BYTES,
        );
        let chunk = Bytes::from(vec![0u8; 3 * PART_BYTES + 5]);
        put_parts(&mut writer, chunk).await.expect("put");
        writer.finish().await.expect("finish");
        assert_eq!(counted.parts.load(Ordering::SeqCst), 4);
        let peak = counted.peak.load(Ordering::SeqCst);
        assert!(peak <= PART_CONCURRENCY, "{peak} parts in flight");
    }

    fn key(value: &str) -> BlobKey {
        BlobKey::new(value).expect("test key is valid")
    }

    #[test]
    fn keys_come_back_only_from_under_the_prefix() {
        let prefix = key("tenant-a");
        assert_eq!(
            ObjectBlobStore::key_of(Some(&prefix), &Path::from("tenant-a/jobs/x")),
            Some(key("jobs/x"))
        );
        assert_eq!(
            ObjectBlobStore::key_of(Some(&prefix), &Path::from("tenant-ab/jobs/x")),
            None
        );
        assert_eq!(
            ObjectBlobStore::key_of(None, &Path::from("Upper/x")),
            None,
            "an object this store could not have written is skipped"
        );
    }
}
