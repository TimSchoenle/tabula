//! How a redeemed download reaches the subject: streamed by the host, or by a redirect to a
//! presigned URL of the blob store.

use std::time::Duration;

use futures::{StreamExt as _, stream};
use secrecy::SecretString;
use tabula_core::{
    BlobClass, BlobError, BlobKey, BlobStores, ByteStream, DeliveryFormat, DownloadGrant,
    KeyProvider, PresignOptions, StoreId,
};

use crate::assemble::{ArchiveConfig, volume_file_name};
use crate::metrics::DOWNLOADS;
use crate::seal::{OpenError, SealedVolume, open_volume, open_volume_range};

/// How long a redirect URL stays valid unless configured otherwise.
pub const DEFAULT_REDIRECT_TTL: Duration = Duration::from_mins(5);
/// The longest redirect lifetime accepted: a URL cannot be revoked once handed out.
pub const MAX_REDIRECT_TTL: Duration = Duration::from_hours(1);

/// How the host hands a redeemed volume to its subject.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DeliveryChannel {
    /// The host streams every volume itself: it opens a sealed one, and passes an AES ZIP on as
    /// stored.
    HostStream,
    /// The host answers with a redirect to a presigned URL of the blob store, minted per
    /// redemption and valid for `ttl`, so the bytes never pass through it. Only an
    /// [`AesZip`](DeliveryFormat::AesZip) volume is redirected; a sealed one, which only the host
    /// can open, is still streamed.
    PresignedRedirect {
        /// How long the URL stays valid. Anyone holding it can download until then, however
        /// often, so keep it to minutes.
        ttl: Duration,
    },
}

/// Error returned at startup for a delivery set-up that cannot work.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidDelivery {
    /// Redirects were asked for, but volumes are sealed, which no subject could open.
    #[error("presigned redirects need the aes_zip format; sealed volumes are streamed by the host")]
    SealedRedirect,
    /// The redirect lifetime is zero or longer than [`MAX_REDIRECT_TTL`].
    #[error("a redirect lifetime of {0:?} is outside 1s..=1h")]
    RedirectTtl(Duration),
    /// A store new volumes may be placed in cannot presign URLs.
    #[error("blob store {0} may hold new volumes but cannot presign URLs")]
    NoPresign(StoreId),
    /// The sweeper's purge drain is shorter than the redirect lifetime, so a URL handed out for
    /// a volume's last download could outlive its blob.
    #[error("a purge drain of {drain:?} is shorter than the redirect lifetime of {ttl:?}")]
    DrainBelowRedirect {
        /// The sweeper's drain.
        drain: Duration,
        /// The redirect lifetime.
        ttl: Duration,
    },
    /// The placement policy names a store that is not configured.
    #[error("the placement policy names blob store {0:?}, which is not configured")]
    UnknownStore(String),
}

/// A redeemed volume, ready to hand over.
#[non_exhaustive]
pub enum Download {
    /// Redirect the subject here (`302 Found`). The URL is a bearer credential for the volume
    /// until it expires: put it in the `Location` header only, never in a log.
    Redirect {
        /// The presigned URL.
        url: SecretString,
    },
    /// Stream this body to the subject.
    Stream {
        /// The volume's bytes. A chunk that fails ends the stream with an error; what came
        /// before it must not be presented as complete.
        body: ByteStream,
        /// The body's size in bytes.
        bytes: u64,
        /// The name to offer the download under (`Content-Disposition`).
        file_name: String,
    },
}

impl std::fmt::Debug for Download {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Redirect { .. } => f.debug_struct("Redirect").finish_non_exhaustive(),
            Self::Stream {
                bytes, file_name, ..
            } => f
                .debug_struct("Stream")
                .field("bytes", bytes)
                .field("file_name", file_name)
                .finish_non_exhaustive(),
        }
    }
}

/// Serves redeemed download grants over one [`DeliveryChannel`].
///
/// Build it once at startup: [`Delivery::new`] refuses a set-up that would fail on every
/// download. Cheap to share; it holds no store or key.
#[derive(Clone, Debug)]
pub struct Delivery {
    channel: DeliveryChannel,
    prefix: String,
}

impl Delivery {
    /// Checks `channel` against the archive configuration and the stores new volumes may be
    /// placed in ([`BlobStores::candidates`] for [`BlobClass::Deliverable`]).
    ///
    /// # Errors
    /// [`InvalidDelivery::SealedRedirect`] for redirects over the sealed format,
    /// [`InvalidDelivery::RedirectTtl`] for a lifetime outside 1 second to 1 hour, and
    /// [`InvalidDelivery::NoPresign`] for a candidate store without a presigner.
    pub fn new(
        channel: DeliveryChannel,
        config: &ArchiveConfig,
        blobs: &BlobStores,
    ) -> Result<Self, InvalidDelivery> {
        if let DeliveryChannel::PresignedRedirect { ttl } = channel {
            if config.format() != DeliveryFormat::AesZip {
                return Err(InvalidDelivery::SealedRedirect);
            }
            if ttl < Duration::from_secs(1) || ttl > MAX_REDIRECT_TTL {
                return Err(InvalidDelivery::RedirectTtl(ttl));
            }
            let candidates = blobs
                .candidates(BlobClass::Deliverable)
                .map_err(|err| match err {
                    BlobError::UnknownStore(id) => InvalidDelivery::UnknownStore(id),
                    other => InvalidDelivery::UnknownStore(other.to_string()),
                })?;
            for (id, store) in candidates {
                if store.presigner().is_none() {
                    return Err(InvalidDelivery::NoPresign(id));
                }
            }
        }
        Ok(Self {
            channel,
            prefix: config.prefix().to_owned(),
        })
    }

    /// Checks the sweeper's [`drain`](tabula_core::ArtifactStore::claim_purges) against the
    /// redirect lifetime. The sweeper deletes an exhausted or expired volume `drain` after its
    /// last download, so a redirect minted for that download must expire first, or the subject
    /// follows it to a deleted blob with the download already counted. Call it at startup with
    /// the drain the sweepers run with; raise the drain rather than shorten the lifetime below
    /// what a browser needs.
    ///
    /// # Errors
    /// [`InvalidDelivery::DrainBelowRedirect`] when redirecting with a lifetime above `drain`.
    pub const fn check_drain(&self, drain: Duration) -> Result<(), InvalidDelivery> {
        match self.channel {
            DeliveryChannel::PresignedRedirect { ttl } if ttl.as_nanos() > drain.as_nanos() => {
                Err(InvalidDelivery::DrainBelowRedirect { drain, ttl })
            }
            _ => Ok(()),
        }
    }

    /// The channel downloads go over.
    #[must_use]
    pub const fn channel(&self) -> DeliveryChannel {
        self.channel
    }

    /// Hands over the volume `grant` names: a redirect for an AES ZIP under
    /// [`DeliveryChannel::PresignedRedirect`] whose store can presign, a stream otherwise. A
    /// sealed volume is opened, and its first chunk authenticated, before this returns.
    ///
    /// The redemption already counted the download. When this fails, give it back with
    /// [`TicketStore::refund_download`](tabula_core::TicketStore::refund_download).
    ///
    /// # Errors
    /// [`OpenError::Blob`] when the store is unknown, the blob is missing or signing fails,
    /// [`OpenError::Key`] when no key opens a sealed volume, and [`OpenError::Tampered`] when the
    /// stored size or contents are not the recorded ones.
    pub async fn open(
        &self,
        blobs: &BlobStores,
        keys: &dyn KeyProvider,
        grant: &DownloadGrant,
    ) -> Result<Download, OpenError> {
        let store = blobs.get(&grant.store)?;
        let file_name = volume_file_name(&self.prefix, grant.job, grant.volume);
        if grant.format != DeliveryFormat::AesZip {
            let sealed = SealedVolume {
                artifact: grant.artifact,
                volume: grant.volume,
                blob_key: grant.blob_key.clone(),
                wrapped_key: grant.wrapped_key.clone(),
                bytes: grant.bytes,
            };
            let body = open_volume(store, keys, &sealed).await?;
            return Ok(Download::Stream {
                body,
                bytes: grant.bytes,
                file_name,
            });
        }
        let key = BlobKey::new(grant.blob_key.clone()).map_err(BlobError::from)?;
        if let (DeliveryChannel::PresignedRedirect { ttl }, Some(presigner)) =
            (self.channel, store.presigner())
        {
            let options = PresignOptions::new(ttl)
                .with_download_name(&file_name)
                .map_err(|e| BlobError::Unsupported(e.to_string()))?;
            let url = presigner.presign_get(&key, options).await?;
            crate::metrics::counter!(DOWNLOADS, "kind" => "full").increment(1);
            return Ok(Download::Redirect { url });
        }
        // A store that cannot presign holds volumes from before a change of placement: they
        // are still served, by the host.
        let meta = store
            .head(&key)
            .await?
            .ok_or_else(|| BlobError::NotFound(grant.blob_key.clone()))?;
        if meta.bytes != grant.bytes {
            return Err(OpenError::Tampered);
        }
        let body = store.get_stream(&key).await?;
        crate::metrics::counter!(DOWNLOADS, "kind" => "full").increment(1);
        Ok(Download::Stream {
            body: checked_len(body, grant.bytes),
            bytes: grant.bytes,
            file_name,
        })
    }

    /// Hands over bytes `start..end` of the volume `grant` names, for a resumed download: the
    /// same redirect as [`open`](Self::open) for a volume it would redirect, where the subject's
    /// client asks the store for the range itself, and a stream of just those bytes otherwise.
    /// `end` past the volume is clamped to it.
    ///
    /// The redemption already counted the download. When this fails, give it back with
    /// [`TicketStore::refund_download`](tabula_core::TicketStore::refund_download).
    ///
    /// # Errors
    /// As [`open`](Self::open); also [`OpenError::Tampered`] for an empty range.
    pub async fn open_range(
        &self,
        blobs: &BlobStores,
        keys: &dyn KeyProvider,
        grant: &DownloadGrant,
        start: u64,
        end: u64,
    ) -> Result<Download, OpenError> {
        let end = end.min(grant.bytes);
        if start >= end {
            return Err(OpenError::Tampered);
        }
        let store = blobs.get(&grant.store)?;
        let file_name = volume_file_name(&self.prefix, grant.job, grant.volume);
        if grant.format != DeliveryFormat::AesZip {
            let sealed = SealedVolume {
                artifact: grant.artifact,
                volume: grant.volume,
                blob_key: grant.blob_key.clone(),
                wrapped_key: grant.wrapped_key.clone(),
                bytes: grant.bytes,
            };
            let body = open_volume_range(store, keys, &sealed, start, end).await?;
            return Ok(Download::Stream {
                body,
                bytes: end - start,
                file_name,
            });
        }
        if matches!(self.channel, DeliveryChannel::PresignedRedirect { .. })
            && store.presigner().is_some()
        {
            return self.open(blobs, keys, grant).await;
        }
        let key = BlobKey::new(grant.blob_key.clone()).map_err(BlobError::from)?;
        let meta = store
            .head(&key)
            .await?
            .ok_or_else(|| BlobError::NotFound(grant.blob_key.clone()))?;
        if meta.bytes != grant.bytes {
            return Err(OpenError::Tampered);
        }
        let body = store.get_range(&key, start, end).await?;
        crate::metrics::counter!(DOWNLOADS, "kind" => "range").increment(1);
        Ok(Download::Stream {
            body: checked_len(body, end - start),
            bytes: end - start,
            file_name,
        })
    }
}

/// Ends `body` with an error if it yields more or fewer than `expected` bytes, so a blob replaced
/// after its size was checked does not pass as the recorded volume. Its contents are the AES ZIP's
/// own to authenticate: each entry carries a MAC the subject's tool checks.
fn checked_len(body: ByteStream, expected: u64) -> ByteStream {
    // `None` once the stream has ended or failed: the source is not polled again.
    let state = Some((body, 0u64));
    Box::pin(stream::unfold(state, move |state| async move {
        let (mut body, seen) = state?;
        match body.next().await {
            Some(Ok(chunk)) => {
                let seen = seen.saturating_add(u64::try_from(chunk.len()).unwrap_or(u64::MAX));
                if seen > expected {
                    let err = std::io::Error::other("the volume is longer than recorded");
                    Some((Err(err), None))
                } else {
                    Some((Ok(chunk), Some((body, seen))))
                }
            }
            Some(Err(err)) => Some((Err(err), None)),
            None if seen < expected => {
                let err = std::io::Error::other("the volume is shorter than recorded");
                Some((Err(err), None))
            }
            None => None,
        }
    }))
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::Arc;

    use async_trait::async_trait;
    use bytes::Bytes;
    use secrecy::ExposeSecret as _;
    use tabula_blob::FsBlobStore;
    use tabula_core::{
        ArtifactId, BlobMeta, BlobStore, JobId, KeyStream, PresignGet, Single, SubjectRef,
    };

    use tabula_core::placement::{ByClass, Shards};

    use super::*;
    use crate::keys::generate_data_key;
    use crate::keys::tests::ring;
    use crate::seal::{Sealer, context};

    /// A filesystem store that also presigns, with a URL that shows what it was asked to sign.
    struct Signing(FsBlobStore);

    #[async_trait]
    impl PresignGet for Signing {
        async fn presign_get(
            &self,
            key: &BlobKey,
            options: PresignOptions,
        ) -> Result<SecretString, BlobError> {
            Ok(SecretString::from(format!(
                "https://signed.test/{key}?ttl={}&cd={}",
                options.expires_in.as_secs(),
                options.content_disposition().unwrap_or_default()
            )))
        }
    }

    #[async_trait]
    impl BlobStore for Signing {
        async fn put_stream(&self, key: &BlobKey, body: ByteStream) -> Result<BlobMeta, BlobError> {
            self.0.put_stream(key, body).await
        }
        async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError> {
            self.0.get_stream(key).await
        }
        async fn get_range(
            &self,
            key: &BlobKey,
            start: u64,
            end: u64,
        ) -> Result<ByteStream, BlobError> {
            self.0.get_range(key, start, end).await
        }
        async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
            self.0.head(key).await
        }
        async fn delete(&self, key: &BlobKey) -> Result<(), BlobError> {
            self.0.delete(key).await
        }
        async fn list_before(
            &self,
            prefix: &BlobKey,
            cutoff: time::OffsetDateTime,
        ) -> Result<KeyStream, BlobError> {
            self.0.list_before(prefix, cutoff).await
        }
        async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
            self.0.delete_prefix(prefix).await
        }
        fn presigner(&self) -> Option<&dyn PresignGet> {
            Some(self)
        }
    }

    struct Dir(PathBuf);

    impl Dir {
        fn new() -> Self {
            Self(std::env::temp_dir().join(format!("tabula-deliver-{}", uuid::Uuid::new_v4())))
        }
        fn store(&self, name: &str) -> FsBlobStore {
            FsBlobStore::new(self.0.join(name)).expect("store")
        }
    }

    impl Drop for Dir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn id(name: &str) -> StoreId {
        StoreId::new(name).expect("id")
    }

    /// Stores `plain` (signing) and `bucket` (presigning), deliverables placed in `bucket`.
    fn stores(dir: &Dir) -> BlobStores {
        BlobStores::new(
            [
                (
                    id("plain"),
                    Arc::new(dir.store("plain")) as Arc<dyn BlobStore>,
                ),
                (id("bucket"), Arc::new(Signing(dir.store("bucket")))),
            ],
            Arc::new(
                ByClass::new(Arc::new(Single(id("plain"))))
                    .with(BlobClass::Deliverable, Arc::new(Single(id("bucket")))),
            ),
        )
        .expect("stores")
    }

    fn config(format: DeliveryFormat) -> ArchiveConfig {
        ArchiveConfig::new("host", 1 << 20, 1 << 10)
            .expect("config")
            .with_format(format)
    }

    const REDIRECT: DeliveryChannel = DeliveryChannel::PresignedRedirect {
        ttl: DEFAULT_REDIRECT_TTL,
    };

    #[test]
    fn startup_refuses_a_redirect_that_cannot_work() {
        let dir = Dir::new();
        let blobs = stores(&dir);
        let aes = config(DeliveryFormat::AesZip);
        assert!(Delivery::new(REDIRECT, &aes, &blobs).is_ok());
        assert_eq!(
            Delivery::new(REDIRECT, &config(DeliveryFormat::Sealed), &blobs).err(),
            Some(InvalidDelivery::SealedRedirect)
        );
        for ttl in [Duration::ZERO, Duration::from_hours(2)] {
            assert_eq!(
                Delivery::new(DeliveryChannel::PresignedRedirect { ttl }, &aes, &blobs).err(),
                Some(InvalidDelivery::RedirectTtl(ttl))
            );
        }
        // Every store may take new volumes when the policy does not say otherwise.
        let opaque = BlobStores::new(
            [
                (id("plain"), Arc::new(dir.store("p2")) as Arc<dyn BlobStore>),
                (id("bucket"), Arc::new(Signing(dir.store("b2")))),
            ],
            Arc::new(Shards::even([id("plain"), id("bucket")]).expect("shards")),
        )
        .expect("stores");
        assert_eq!(
            Delivery::new(REDIRECT, &aes, &opaque).err(),
            Some(InvalidDelivery::NoPresign(id("plain")))
        );
        let unknown = BlobStores::new(
            [(id("plain"), Arc::new(dir.store("p3")) as Arc<dyn BlobStore>)],
            Arc::new(Single(id("gone"))),
        )
        .expect("stores");
        assert!(matches!(
            Delivery::new(REDIRECT, &aes, &unknown),
            Err(InvalidDelivery::UnknownStore(ref s)) if s == "gone"
        ));
        // Streaming needs no presigner.
        assert!(Delivery::new(DeliveryChannel::HostStream, &aes, &unknown).is_ok());
    }

    async fn put(blobs: &BlobStores, store: &str, key: &str, data: Vec<u8>) -> u64 {
        let body: ByteStream = Box::pin(futures::stream::iter([Ok(Bytes::from(data))]));
        blobs
            .get(&id(store))
            .expect("store")
            .put_stream(&BlobKey::new(key).expect("key"), body)
            .await
            .expect("put")
            .bytes
    }

    fn grant(store: &str, key: &str, format: DeliveryFormat, bytes: u64) -> DownloadGrant {
        DownloadGrant {
            artifact: ArtifactId::new(),
            job: JobId::from_uuid(uuid::Uuid::from_u128(7)),
            volume: 1,
            subject: SubjectRef::new("s").expect("subject"),
            store: id(store),
            blob_key: key.to_owned(),
            format,
            wrapped_key: tabula_core::WrappedKey {
                key_id: "k1".to_owned(),
                bytes: Vec::new(),
            },
            sha256: String::new(),
            bytes,
        }
    }

    async fn collect(body: ByteStream) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        let mut body = body;
        while let Some(chunk) = body.next().await {
            out.extend_from_slice(&chunk?);
        }
        Ok(out)
    }

    #[tokio::test]
    async fn an_aes_zip_is_redirected_under_its_file_name() {
        let dir = Dir::new();
        let blobs = stores(&dir);
        let keys = ring("k1", &[("k1", 1)]);
        let bytes = put(
            &blobs,
            "bucket",
            "jobs/j/volume-001.zip",
            b"PK-zip".to_vec(),
        )
        .await;
        let delivery =
            Delivery::new(REDIRECT, &config(DeliveryFormat::AesZip), &blobs).expect("delivery");
        let grant = grant(
            "bucket",
            "jobs/j/volume-001.zip",
            DeliveryFormat::AesZip,
            bytes,
        );
        let Download::Redirect { url } = delivery.open(&blobs, &keys, &grant).await.expect("open")
        else {
            panic!("a redirect expected");
        };
        let name = volume_file_name("host", grant.job, 1);
        assert_eq!(
            url.expose_secret(),
            format!(
                "https://signed.test/jobs/j/volume-001.zip?ttl=300&cd=attachment; filename=\"{name}\""
            )
        );
    }

    /// An AES ZIP in a store that cannot presign, or under the streaming channel, is passed on as
    /// stored; one whose size is not the recorded one is refused.
    #[tokio::test]
    async fn an_aes_zip_is_streamed_as_stored_otherwise() {
        let dir = Dir::new();
        let blobs = stores(&dir);
        let keys = ring("k1", &[("k1", 1)]);
        let data = b"PK-zip-bytes".to_vec();
        let bytes = put(&blobs, "plain", "old/volume-001.zip", data.clone()).await;
        let redirect =
            Delivery::new(REDIRECT, &config(DeliveryFormat::AesZip), &blobs).expect("delivery");
        let stream = Delivery::new(
            DeliveryChannel::HostStream,
            &config(DeliveryFormat::AesZip),
            &blobs,
        )
        .expect("delivery");
        put(&blobs, "bucket", "new/volume-001.zip", data.clone()).await;
        for (delivery, store, key) in [
            (&redirect, "plain", "old/volume-001.zip"),
            (&stream, "bucket", "new/volume-001.zip"),
        ] {
            let grant = grant(store, key, DeliveryFormat::AesZip, bytes);
            let Download::Stream {
                body,
                bytes: size,
                file_name,
            } = delivery.open(&blobs, &keys, &grant).await.expect("open")
            else {
                panic!("a stream expected from {store}");
            };
            assert_eq!(size, bytes);
            assert_eq!(file_name, volume_file_name("host", grant.job, 1));
            assert_eq!(collect(body).await.expect("body"), data);
        }
        let wrong = grant(
            "plain",
            "old/volume-001.zip",
            DeliveryFormat::AesZip,
            bytes + 1,
        );
        assert!(matches!(
            redirect.open(&blobs, &keys, &wrong).await,
            Err(OpenError::Tampered)
        ));
        let missing = grant("plain", "nothing/here.zip", DeliveryFormat::AesZip, bytes);
        assert!(matches!(
            redirect.open(&blobs, &keys, &missing).await,
            Err(OpenError::Blob(BlobError::NotFound(_)))
        ));
    }

    /// A sealed volume is never redirected: the host opens it, whatever the channel.
    #[tokio::test]
    async fn a_sealed_volume_is_opened_by_the_host() {
        let dir = Dir::new();
        let blobs = stores(&dir);
        let keys = ring("k1", &[("k1", 1)]);
        let artifact = ArtifactId::new();
        let data_key = generate_data_key();
        let mut cipher = Sealer::new(&data_key, artifact, 1).expect("sealer");
        let mut body = Vec::new();
        cipher.push(b"plain archive", &mut body).expect("push");
        cipher.finish(&mut body).expect("finish");
        put(&blobs, "bucket", "jobs/j/volume-001.zip.enc", body).await;
        let mut grant = grant(
            "bucket",
            "jobs/j/volume-001.zip.enc",
            DeliveryFormat::Sealed,
            13,
        );
        grant.artifact = artifact;
        grant.wrapped_key = keys.wrap(&data_key, &context(artifact, 1)).expect("wrap");
        let delivery =
            Delivery::new(REDIRECT, &config(DeliveryFormat::AesZip), &blobs).expect("delivery");
        let Download::Stream { body, .. } =
            delivery.open(&blobs, &keys, &grant).await.expect("open")
        else {
            panic!("a stream expected");
        };
        assert_eq!(collect(body).await.expect("body"), b"plain archive");
    }

    /// A range of a streamed AES ZIP or a sealed volume is just those bytes; a volume that would
    /// be redirected still is, and the subject's client asks the store for the range.
    #[tokio::test]
    async fn a_range_streams_only_its_bytes_unless_redirected() {
        let dir = Dir::new();
        let blobs = stores(&dir);
        let keys = ring("k1", &[("k1", 1)]);
        let data = b"PK-zip-bytes".to_vec();
        let bytes = put(&blobs, "plain", "old/volume-001.zip", data.clone()).await;
        put(&blobs, "bucket", "new/volume-001.zip", data.clone()).await;
        let redirect =
            Delivery::new(REDIRECT, &config(DeliveryFormat::AesZip), &blobs).expect("delivery");
        let stream = Delivery::new(
            DeliveryChannel::HostStream,
            &config(DeliveryFormat::AesZip),
            &blobs,
        )
        .expect("delivery");

        let plain = grant("plain", "old/volume-001.zip", DeliveryFormat::AesZip, bytes);
        let Download::Stream {
            body, bytes: size, ..
        } = redirect
            .open_range(&blobs, &keys, &plain, 3, 6)
            .await
            .expect("open")
        else {
            panic!("a stream expected from a store that cannot presign");
        };
        assert_eq!(size, 3);
        assert_eq!(collect(body).await.expect("body"), b"zip");
        let Download::Stream {
            body, bytes: size, ..
        } = stream
            .open_range(&blobs, &keys, &plain, 9, 500)
            .await
            .expect("open")
        else {
            panic!("a stream expected");
        };
        assert_eq!(size, 3, "the end is clamped to the volume");
        assert_eq!(collect(body).await.expect("body"), b"tes");
        assert!(matches!(
            stream
                .open_range(&blobs, &keys, &plain, bytes, bytes + 1)
                .await,
            Err(OpenError::Tampered)
        ));

        let signed = grant(
            "bucket",
            "new/volume-001.zip",
            DeliveryFormat::AesZip,
            bytes,
        );
        assert!(matches!(
            redirect.open_range(&blobs, &keys, &signed, 3, 6).await,
            Ok(Download::Redirect { .. })
        ));

        let artifact = ArtifactId::new();
        let data_key = generate_data_key();
        let mut cipher = Sealer::new(&data_key, artifact, 1).expect("sealer");
        let mut sealed_body = Vec::new();
        cipher
            .push(b"plain archive", &mut sealed_body)
            .expect("push");
        cipher.finish(&mut sealed_body).expect("finish");
        put(&blobs, "bucket", "jobs/j/volume-001.zip.enc", sealed_body).await;
        let mut sealed = grant(
            "bucket",
            "jobs/j/volume-001.zip.enc",
            DeliveryFormat::Sealed,
            13,
        );
        sealed.artifact = artifact;
        sealed.wrapped_key = keys.wrap(&data_key, &context(artifact, 1)).expect("wrap");
        let Download::Stream {
            body, bytes: size, ..
        } = redirect
            .open_range(&blobs, &keys, &sealed, 6, 13)
            .await
            .expect("open")
        else {
            panic!("a sealed volume is streamed");
        };
        assert_eq!(size, 7);
        assert_eq!(collect(body).await.expect("body"), b"archive");
    }

    #[tokio::test]
    async fn a_body_of_the_wrong_length_ends_in_an_error() {
        let chunks = |parts: &[&'static [u8]]| -> ByteStream {
            let items: Vec<std::io::Result<Bytes>> =
                parts.iter().map(|p| Ok(Bytes::from_static(p))).collect();
            Box::pin(futures::stream::iter(items))
        };
        assert_eq!(
            collect(checked_len(chunks(&[b"ab", b"cd"]), 4))
                .await
                .expect("exact"),
            b"abcd"
        );
        assert!(
            collect(checked_len(chunks(&[b"ab", b"cd"]), 3))
                .await
                .is_err()
        );
        assert!(collect(checked_len(chunks(&[b"ab"]), 3)).await.is_err());
        // Nothing follows the error, and the source is not read past it.
        let source: ByteStream = Box::pin(
            futures::stream::iter([
                Ok(Bytes::from_static(b"abcd")),
                Ok(Bytes::from_static(b"ef")),
            ])
            .chain(futures::stream::poll_fn(
                |_| -> std::task::Poll<Option<std::io::Result<Bytes>>> {
                    panic!("the source was polled after the length check failed")
                },
            )),
        );
        let mut long = checked_len(source, 4);
        assert!(long.next().await.expect("first").is_ok());
        assert!(long.next().await.expect("error").is_err());
        assert!(long.next().await.is_none());
    }

    #[test]
    fn a_redirect_must_expire_before_the_sweeper_drains_its_blob() {
        let dir = Dir::new();
        let blobs = stores(&dir);
        let redirect =
            Delivery::new(REDIRECT, &config(DeliveryFormat::AesZip), &blobs).expect("delivery");
        assert_eq!(redirect.check_drain(DEFAULT_REDIRECT_TTL), Ok(()));
        assert_eq!(
            redirect.check_drain(Duration::from_mins(1)),
            Err(InvalidDelivery::DrainBelowRedirect {
                drain: Duration::from_mins(1),
                ttl: DEFAULT_REDIRECT_TTL
            })
        );
        let stream = Delivery::new(
            DeliveryChannel::HostStream,
            &config(DeliveryFormat::AesZip),
            &blobs,
        )
        .expect("delivery");
        assert_eq!(stream.check_drain(Duration::ZERO), Ok(()));
    }

    #[test]
    fn a_redirect_does_not_print_its_url() {
        let download = Download::Redirect {
            url: SecretString::from("https://signed.test/secret-signature"),
        };
        assert!(!format!("{download:?}").contains("secret"));
    }
}
