//! The `BlobStore` contract, run against the filesystem store and an S3-compatible server
//! (`RustFS` in a container), so both backends keep behaving the same.
#![cfg(feature = "integration")]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use dsr_blob::{FsBlobStore, S3BlobStore, S3Settings};
use dsr_core::{BlobError, BlobKey, BlobStore, ByteStream};
use futures::{StreamExt as _, TryStreamExt as _, stream};
use secrecy::SecretString;
use testcontainers::core::{ExecCommand, IntoContainerPort as _};
use testcontainers::runners::AsyncRunner as _;
use testcontainers::{ContainerAsync, GenericImage, ImageExt as _};
use time::OffsetDateTime;
use tokio::sync::OnceCell;
use uuid::Uuid;

/// Pinned by digest like every image in `deploy/docker-compose.yml`.
const IMAGE: &str = "rustfs/rustfs";
const TAG: &str = "1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c";
const ACCESS: &str = "dsrconformance";
const SECRET: &str = "dsr-conformance-secret-0123456789";
/// Larger than the backend's first part, so the multipart path runs.
const MULTIPART_BYTES: usize = 9 * 1024 * 1024;

struct Server {
    container: ContainerAsync<GenericImage>,
    endpoint: String,
}

static SERVER: OnceCell<Server> = OnceCell::const_new();

/// Runs `curl` inside the container, signed with the root credentials, and returns its output.
/// The engine's client has no bucket administration, and `RustFS` ships `curl` with `SigV4`.
async fn signed_curl(container: &ContainerAsync<GenericImage>, args: &[&str]) -> String {
    let mut command = vec![
        "curl",
        "-sS",
        "--aws-sigv4",
        "aws:amz:us-east-1:s3",
        "--user",
        "dsrconformance:dsr-conformance-secret-0123456789",
    ];
    command.extend_from_slice(args);
    let mut result = container
        .exec(ExecCommand::new(command))
        .await
        .expect("exec curl");
    let out = result.stdout_to_vec().await.expect("curl stdout");
    String::from_utf8_lossy(&out).into_owned()
}

async fn server() -> &'static Server {
    SERVER
        .get_or_init(|| async {
            let container = GenericImage::new(IMAGE, TAG)
                .with_exposed_port(9000.tcp())
                .with_env_var("RUSTFS_ACCESS_KEY", ACCESS)
                .with_env_var("RUSTFS_SECRET_KEY", SECRET)
                .start()
                .await
                .expect("start rustfs (is Docker running?)");
            let port = container
                .get_host_port_ipv4(9000.tcp())
                .await
                .expect("mapped port");
            Server {
                container,
                endpoint: format!("http://127.0.0.1:{port}"),
            }
        })
        .await
}

/// A fresh bucket on the shared server, created once the server answers.
async fn s3_store(prefix: Option<&str>) -> (S3BlobStore, String) {
    let server = server().await;
    let bucket = format!("t-{}", Uuid::new_v4().simple());
    let url = format!("http://127.0.0.1:9000/{bucket}");
    let mut created = false;
    for _ in 0..60 {
        let code = signed_curl(
            &server.container,
            &["-o", "/dev/null", "-w", "%{http_code}", "-X", "PUT", &url],
        )
        .await;
        if code.trim() == "200" {
            created = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert!(created, "bucket {bucket} was never created");
    let mut settings = S3Settings::new(
        "us-east-1",
        bucket.clone(),
        SecretString::from(ACCESS),
        SecretString::from(SECRET),
    )
    .with_endpoint(server.endpoint.clone())
    .with_path_style(true);
    if let Some(prefix) = prefix {
        settings = settings.with_prefix(key(prefix));
    }
    (S3BlobStore::new(&settings).expect("client"), bucket)
}

struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fs_store() -> (FsBlobStore, Scratch) {
    let dir = std::env::temp_dir().join(format!("dsr-blob-conformance-{}", Uuid::new_v4()));
    let store = FsBlobStore::new(&dir).expect("fs store");
    (store, Scratch(dir))
}

fn key(value: &str) -> BlobKey {
    BlobKey::new(value).expect("test key is valid")
}

fn body(bytes: &[u8]) -> ByteStream {
    // Odd-sized chunks, so no backend can lean on chunk boundaries lining up with anything.
    let chunks: Vec<std::io::Result<Bytes>> = bytes
        .chunks(70_001)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    Box::pin(stream::iter(chunks))
}

fn pattern(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect()
}

async fn read_all(stream: ByteStream) -> Vec<u8> {
    let chunks: Vec<Bytes> = stream.try_collect().await.expect("read");
    chunks.concat()
}

async fn round_trip(store: &dyn BlobStore) {
    for len in [0, 11, MULTIPART_BYTES] {
        let k = key(&format!("jobs/rt/{len}"));
        let data = pattern(len);
        let meta = store.put_stream(&k, body(&data)).await.expect("put");
        assert_eq!(meta.bytes, u64::try_from(len).expect("len"));
        assert_eq!(
            read_all(store.get_stream(&k).await.expect("get")).await,
            data
        );
        assert_eq!(
            store.head(&k).await.expect("head").map(|m| m.bytes),
            Some(meta.bytes)
        );
    }
    let missing = key("jobs/rt/none");
    assert!(matches!(
        store.get_stream(&missing).await,
        Err(BlobError::NotFound(_))
    ));
    assert!(matches!(
        store.get_range(&missing, 0, 1).await,
        Err(BlobError::NotFound(_))
    ));
    assert_eq!(store.head(&missing).await.expect("head"), None);
    store
        .delete(&missing)
        .await
        .expect("deleting a missing blob succeeds");
}

async fn range_read(store: &dyn BlobStore) {
    let k = key("jobs/range/blob");
    let data = pattern(200_000);
    store.put_stream(&k, body(&data)).await.expect("put");
    for (start, end) in [
        (0, 1),
        (5, 70_010),
        (70_001, 140_002),
        (199_990, 200_000),
        (199_990, 999_999),
        (0, 200_000),
    ] {
        let got = read_all(store.get_range(&k, start, end).await.expect("range")).await;
        let s = usize::try_from(start).expect("start");
        let e = usize::try_from(end.min(200_000)).expect("end");
        assert_eq!(got, data[s..e], "range {start}..{end}");
    }
    for (start, end) in [(10, 10), (20, 5), (200_000, 200_010), (300_000, 300_001)] {
        let got = read_all(store.get_range(&k, start, end).await.expect("range")).await;
        assert!(got.is_empty(), "range {start}..{end} must be empty");
    }
}

async fn prefix_delete(store: &dyn BlobStore) {
    for name in ["p/abc/x", "p/abc/s/y", "p/abcd/x", "p/single"] {
        store.put_stream(&key(name), body(b"1")).await.expect("put");
    }
    assert_eq!(store.delete_prefix(&key("p/abc")).await.expect("delete"), 2);
    for gone in ["p/abc/x", "p/abc/s/y"] {
        assert_eq!(store.head(&key(gone)).await.expect("head"), None, "{gone}");
    }
    assert!(store.head(&key("p/abcd/x")).await.expect("head").is_some());
    assert_eq!(store.delete_prefix(&key("p/abc")).await.expect("again"), 0);
    // A prefix that names one blob deletes that blob.
    assert_eq!(
        store.delete_prefix(&key("p/single")).await.expect("delete"),
        1
    );
    assert_eq!(store.head(&key("p/single")).await.expect("head"), None);
}

async fn traversal(store: &dyn BlobStore) {
    for bad in ["../escape", "a/../b", "/abs", "a\\b", "Upper", ".tmp/x"] {
        assert!(BlobKey::new(bad).is_err(), "{bad:?} must be rejected");
    }
    let listed: Vec<BlobKey> = store
        .list_before(
            &key("jobs"),
            OffsetDateTime::now_utc() + time::Duration::hours(1),
        )
        .await
        .expect("list")
        .try_collect()
        .await
        .expect("keys");
    assert!(
        listed.iter().all(|k| k.as_str().starts_with("jobs/")),
        "{listed:?}"
    );
}

/// `list_before` is what the sweeps key on: a blob is listed only once it is older than the cutoff.
async fn listing_honours_the_cutoff(store: &dyn BlobStore) {
    let k = key("cutoff/blob");
    store.put_stream(&k, body(b"1")).await.expect("put");
    let list = |cutoff: OffsetDateTime| async move {
        let keys: Vec<BlobKey> = store
            .list_before(&key("cutoff"), cutoff)
            .await
            .expect("list")
            .try_collect()
            .await
            .expect("keys");
        keys
    };
    let now = OffsetDateTime::now_utc();
    assert_eq!(
        list(now - time::Duration::hours(1)).await,
        Vec::<BlobKey>::new()
    );
    assert_eq!(list(now + time::Duration::hours(1)).await, vec![k]);
}

async fn failed_upload(store: &dyn BlobStore, len: usize) {
    let k = key(&format!("jobs/failed/{len}"));
    let failing: ByteStream = Box::pin(
        stream::iter(vec![Ok(Bytes::from(pattern(len)))])
            .chain(stream::iter(vec![Err(std::io::Error::other("dropped"))])),
    );
    assert!(store.put_stream(&k, failing).await.is_err());
    assert_eq!(store.head(&k).await.expect("head"), None);
}

async fn conformance(store: &dyn BlobStore) {
    round_trip(store).await;
    range_read(store).await;
    prefix_delete(store).await;
    traversal(store).await;
    listing_honours_the_cutoff(store).await;
    failed_upload(store, 10).await;
    failed_upload(store, MULTIPART_BYTES).await;
}

#[tokio::test]
async fn the_filesystem_store_conforms() {
    let (store, _scratch) = fs_store();
    conformance(&store).await;
}

#[tokio::test]
async fn the_s3_store_conforms() {
    let (store, _bucket) = s3_store(None).await;
    conformance(&store).await;
}

#[tokio::test]
async fn the_s3_store_conforms_under_a_prefix() {
    let (store, _bucket) = s3_store(Some("tenant-a")).await;
    conformance(&store).await;
}

/// Pins the abandoned multipart upload: a stream that fails after the first part has gone up
/// must abort the upload, or its parts (subject data, invisible to listings and billed) stay in
/// the bucket until a lifecycle rule happens to remove them.
#[tokio::test]
async fn a_failed_multipart_upload_leaves_no_parts() {
    let (store, bucket) = s3_store(None).await;
    failed_upload(&store, 3 * MULTIPART_BYTES).await;
    let server = server().await;
    let uploads = signed_curl(
        &server.container,
        &[&format!("http://127.0.0.1:9000/{bucket}?uploads")],
    )
    .await;
    assert!(
        !uploads.contains("<UploadId>"),
        "multipart upload left open: {uploads}"
    );
}

/// Pins the paginated prefix delete: `ListObjectsV2` and `DeleteObjects` both stop at a thousand
/// keys, so a prefix with more than that must still be emptied in one call.
#[tokio::test]
async fn a_prefix_delete_crosses_listing_pages() {
    let (store, _bucket) = s3_store(None).await;
    let store = Arc::new(store);
    stream::iter(0..1_050)
        .map(|i| {
            let store = Arc::clone(&store);
            async move {
                store
                    .put_stream(&key(&format!("many/{i:05}")), body(&[1]))
                    .await
                    .expect("put");
            }
        })
        .buffer_unordered(32)
        .collect::<()>()
        .await;
    assert_eq!(
        store.delete_prefix(&key("many")).await.expect("delete"),
        1_050
    );
    let left: Vec<BlobKey> = store
        .list_before(
            &key("many"),
            OffsetDateTime::now_utc() + time::Duration::hours(1),
        )
        .await
        .expect("list")
        .try_collect()
        .await
        .expect("keys");
    assert!(left.is_empty(), "{} left", left.len());
}
