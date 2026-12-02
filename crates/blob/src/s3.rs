//! S3-compatible blob store over `object_store`: multipart uploads that are aborted on failure,
//! ranged reads, and batch deletes.
//!
//! Keys pass the same [`BlobKey`] rules as the filesystem store, then sit under an optional
//! prefix in one bucket. Nothing here relies on a provider extension, so any server that speaks
//! `PutObject`, multipart upload, ranged `GetObject`, `ListObjectsV2` and `DeleteObjects` works.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::{Bytes, BytesMut};
use dsr_core::{BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, KeyStream};
use futures::{StreamExt as _, TryStreamExt as _, stream};
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path;
use object_store::{
    GetOptions, GetRange, ObjectStore, ObjectStoreExt as _, PutPayload, WriteMultipart,
};
use secrecy::{ExposeSecret as _, SecretString};
use time::OffsetDateTime;

/// Bytes buffered before an upload turns multipart, and the size of each part after that. S3
/// refuses parts under 5 MiB other than the last.
const PART_BYTES: usize = 8 * 1024 * 1024;
/// Parts uploaded at once by one write.
///
/// One write holds up to this many parts in flight plus one filling, so this bounds its memory
/// at `(PART_CONCURRENCY + 1) * PART_BYTES`, per concurrent task of the host.
const PART_CONCURRENCY: usize = 2;
// At 4 parts in flight, four concurrent tasks held ~160 MiB of upload buffers, a third of the
// privacy service's 512 MiB limit.
const _: () = assert!((PART_CONCURRENCY + 1) * PART_BYTES <= 24 * 1024 * 1024);

/// Where an [`S3BlobStore`] keeps its objects, and the credentials it signs requests with.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct S3Settings {
    /// Base URL of the service, such as `https://s3.eu-central-1.amazonaws.com` or
    /// `http://rustfs:9000`; such a service root needs `path_style`, and without it the endpoint
    /// must be the bucket's own URL. `None` uses AWS's endpoint for the region. Plain `http://`
    /// is accepted only when spelled out here.
    pub endpoint: Option<String>,
    /// Signing region.
    pub region: String,
    /// Bucket every object goes into. It must exist.
    pub bucket: String,
    /// Addresses the bucket in the path (`endpoint/bucket/key`) instead of the host name.
    /// Required when `endpoint` is a service root, as with most self-hosted servers.
    pub path_style: bool,
    /// Access key id.
    pub access_key_id: SecretString,
    /// Secret access key.
    pub secret_access_key: SecretString,
    /// Key prefix every object is stored under, so one bucket can hold several stores.
    pub prefix: Option<BlobKey>,
}

impl S3Settings {
    /// Settings for `bucket` in `region` with the given credentials, AWS's endpoint, virtual-host
    /// addressing and no prefix.
    #[must_use]
    pub fn new(
        region: impl Into<String>,
        bucket: impl Into<String>,
        access_key_id: SecretString,
        secret_access_key: SecretString,
    ) -> Self {
        Self {
            endpoint: None,
            region: region.into(),
            bucket: bucket.into(),
            path_style: false,
            access_key_id,
            secret_access_key,
            prefix: None,
        }
    }

    /// The same settings against `endpoint`.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
        self
    }

    /// The same settings with path-style addressing switched on or off.
    #[must_use]
    pub const fn with_path_style(mut self, path_style: bool) -> Self {
        self.path_style = path_style;
        self
    }

    /// The same settings with every key stored under `prefix`.
    #[must_use]
    pub fn with_prefix(mut self, prefix: BlobKey) -> Self {
        self.prefix = Some(prefix);
        self
    }
}

/// Blob store that keeps each key as an object in an S3-compatible bucket.
#[derive(Clone, Debug)]
pub struct S3BlobStore {
    client: Arc<AmazonS3>,
    prefix: Option<BlobKey>,
}

fn backend(error: object_store::Error) -> BlobError {
    BlobError::Backend(Box::new(error))
}

fn not_found(key: &BlobKey, error: object_store::Error) -> BlobError {
    match error {
        object_store::Error::NotFound { .. } => BlobError::NotFound(key.as_str().to_owned()),
        other => backend(other),
    }
}

impl S3BlobStore {
    /// Builds a client for `settings`. Makes no request, so a wrong bucket or credential shows up
    /// on the first operation.
    ///
    /// # Errors
    /// [`BlobError::Backend`] for settings the client refuses, such as a malformed endpoint.
    pub fn new(settings: &S3Settings) -> Result<Self, BlobError> {
        // The client keeps its own copy of both credentials to sign every request; this is the
        // one place they leave their wrappers.
        let mut builder = AmazonS3Builder::new()
            .with_region(&settings.region)
            .with_bucket_name(&settings.bucket)
            .with_access_key_id(settings.access_key_id.expose_secret())
            .with_secret_access_key(settings.secret_access_key.expose_secret())
            .with_virtual_hosted_style_request(!settings.path_style);
        if let Some(endpoint) = &settings.endpoint {
            builder = builder
                .with_endpoint(endpoint)
                .with_allow_http(endpoint.starts_with("http://"));
        }
        Ok(Self {
            client: Arc::new(builder.build().map_err(backend)?),
            prefix: settings.prefix.clone(),
        })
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
        let body: ByteStream = Box::pin(
            result
                .into_stream()
                .map_err(|e| std::io::Error::other(Box::new(e))),
        );
        Ok(body)
    }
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
    eprintln!("dsr-blob: aborting a multipart upload failed: {error}");
}

/// Completes the upload if the write succeeded, aborts it otherwise.
///
/// Detached and awaited: dropping the returned future (a lost lease, a timeout) must not cancel
/// the completion or the abort halfway and strand the uploaded parts, which hold subject data.
async fn settle(writer: WriteMultipart, outcome: Result<(), BlobError>) -> Result<(), BlobError> {
    tokio::spawn(async move {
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
impl BlobStore for S3BlobStore {
    async fn put_stream(&self, key: &BlobKey, mut body: ByteStream) -> Result<BlobMeta, BlobError> {
        let path = self.path(key)?;
        let mut first = BytesMut::new();
        let mut total = 0u64;
        // A blob that fits one part is a single `PutObject`, which is atomic and leaves nothing
        // behind when the stream fails first.
        while first.len() < PART_BYTES {
            let Some(chunk) = body.next().await else {
                self.client
                    .put(&path, PutPayload::from(first.freeze()))
                    .await
                    .map_err(backend)?;
                return Ok(BlobMeta::new(total));
            };
            let chunk = chunk?;
            total += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
            first.extend_from_slice(&chunk);
        }
        let upload = self.client.put_multipart(&path).await.map_err(backend)?;
        let mut guard = UploadGuard(Some(WriteMultipart::new_with_chunk_size(
            upload, PART_BYTES,
        )));
        let outcome: Result<(), BlobError> = async {
            let writer = guard.0.as_mut().ok_or_else(|| {
                BlobError::Io(std::io::Error::other("multipart upload already finished"))
            })?;
            writer.put(first.freeze());
            while let Some(chunk) = body.next().await {
                let chunk: Bytes = chunk?;
                total += u64::try_from(chunk.len()).unwrap_or(u64::MAX);
                writer
                    .wait_for_capacity(PART_CONCURRENCY)
                    .await
                    .map_err(backend)?;
                writer.put(chunk);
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
        // Clamped against the size first: S3 answers a range past the end with 416, and the
        // contract is a short or empty stream.
        let size = self
            .head(key)
            .await?
            .ok_or_else(|| BlobError::NotFound(key.as_str().to_owned()))?
            .bytes;
        let end = end.min(size);
        if end <= start {
            return Ok(Box::pin(stream::empty()));
        }
        self.read(key, Some(GetRange::Bounded(start..end))).await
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
                    let written = i128::from(meta.last_modified.timestamp_nanos_opt().unwrap_or(0));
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

    async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
        let path = self.path(prefix)?;
        // A listing under `a/b` is `a/b/…` only; a blob stored at `a/b` itself is the other half
        // of the key-path contract.
        let exact = match self.client.head(&path).await {
            Ok(_) => Some(path.clone()),
            Err(object_store::Error::NotFound { .. }) => None,
            Err(other) => return Err(backend(other)),
        };
        let listed = self
            .client
            .list(Some(&path))
            .map_ok(|meta| meta.location)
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
        match first_error {
            Some(error) => Err(backend(error)),
            None => Ok(removed),
        }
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

    fn key(value: &str) -> BlobKey {
        BlobKey::new(value).expect("test key is valid")
    }

    #[test]
    fn keys_come_back_only_from_under_the_prefix() {
        let prefix = key("tenant-a");
        assert_eq!(
            S3BlobStore::key_of(Some(&prefix), &Path::from("tenant-a/jobs/x")),
            Some(key("jobs/x"))
        );
        assert_eq!(
            S3BlobStore::key_of(Some(&prefix), &Path::from("tenant-ab/jobs/x")),
            None
        );
        assert_eq!(
            S3BlobStore::key_of(None, &Path::from("Upper/x")),
            None,
            "an object this store could not have written is skipped"
        );
    }
}
