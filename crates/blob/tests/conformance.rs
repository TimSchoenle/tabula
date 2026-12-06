//! The `BlobStore` contract against an S3-compatible server (`RustFS` in a container), plus the
//! S3-only cases: abandoned multipart uploads and listings past one page. The filesystem and
//! in-memory object stores run the same contract without Docker, in `stores.rs`.
#![cfg(feature = "integration")]

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use object_store::ObjectStore as _;
use secrecy::SecretString;
use tabula_blob::{ObjectBlobStore, S3Settings};
use tabula_core::{BlobKey, BlobStore as _, ByteStream};
use tabula_testkit::blobs::{MULTIPART_BYTES, body, pattern};
use testcontainers::core::{ExecCommand, IntoContainerPort as _};
use testcontainers::runners::AsyncRunner as _;
use testcontainers::{ContainerAsync, GenericImage, ImageExt as _, ReuseDirective};
use time::OffsetDateTime;
use tokio::sync::OnceCell;
use uuid::Uuid;

/// Pinned by digest; Renovate moves it (`customManagers` in `renovate.json`).
const IMAGE: &str = "rustfs/rustfs";
const TAG: &str = "1.0.7@sha256:69bd3c4d8d79b74723bfd68c9fbd9085155d4d4b44a5a136d87502f3075cc68c";
const ACCESS: &str = "tabulaconformance";
const SECRET: &str = "tabula-conformance-secret-0123456789";

struct Server {
    container: ContainerAsync<GenericImage>,
    endpoint: String,
}

/// One named container, reused across runs like the Postgres harness's: a static is never
/// dropped, so a container owned only by this process would outlive every run. Reuse bounds the
/// leak to this one container, and [`sweep_buckets`] removes what earlier runs left in it.
const CONTAINER: &str = "tabula-test-rustfs";
const BUCKET_PREFIX: &str = "t-";
/// Buckets of a run still in progress must survive; older ones are left by exited binaries.
const STALE_AFTER: Duration = Duration::from_secs(3600);

static SERVER: OnceCell<Server> = OnceCell::const_new();

/// Runs `curl` inside the container, signed with the root credentials, and returns the HTTP
/// status and body, or `None` when `curl` itself failed (the server not yet listening, say).
/// The engine's client has no bucket administration, and `RustFS` ships `curl` with `SigV4`.
async fn try_signed_curl(
    container: &ContainerAsync<GenericImage>,
    args: &[&str],
) -> Option<(u16, String)> {
    let mut command = vec![
        "curl",
        "-sS",
        "-w",
        "\n%{http_code}",
        "--aws-sigv4",
        "aws:amz:us-east-1:s3",
        "--user",
        "tabulaconformance:tabula-conformance-secret-0123456789",
    ];
    command.extend_from_slice(args);
    let mut result = container
        .exec(ExecCommand::new(command))
        .await
        .expect("exec curl");
    let out = result.stdout_to_vec().await.expect("curl stdout");
    if result.exit_code().await.expect("curl exit code") != Some(0) {
        return None;
    }
    let out = String::from_utf8_lossy(&out).into_owned();
    let (body, code) = out.rsplit_once('\n')?;
    Some((code.trim().parse().ok()?, body.to_owned()))
}

/// [`try_signed_curl`] for a server known to be up: a transport failure fails the test, so no
/// caller mistakes it for an empty answer.
async fn signed_curl(container: &ContainerAsync<GenericImage>, args: &[&str]) -> (u16, String) {
    try_signed_curl(container, args)
        .await
        .unwrap_or_else(|| panic!("curl {args:?} failed"))
}

fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

async fn server() -> &'static Server {
    SERVER
        .get_or_init(|| async {
            // As in the Postgres harness: a stopped container of this name blocks both reuse and
            // creation, and two binaries starting cold race for the name; the loser retries and
            // reuses the winner's container.
            let mut attempt = 0;
            let container = loop {
                let _ = tokio::task::spawn_blocking(|| {
                    std::process::Command::new("docker")
                        .args(["start", CONTAINER])
                        .stdout(std::process::Stdio::null())
                        .stderr(std::process::Stdio::null())
                        .status()
                })
                .await;
                let started = GenericImage::new(IMAGE, TAG)
                    .with_exposed_port(9000.tcp())
                    .with_env_var("RUSTFS_ACCESS_KEY", ACCESS)
                    .with_env_var("RUSTFS_SECRET_KEY", SECRET)
                    .with_container_name(CONTAINER)
                    .with_reuse(ReuseDirective::Always)
                    .start()
                    .await;
                attempt += 1;
                match started {
                    Ok(container) => break container,
                    Err(err) if attempt < 5 => {
                        eprintln!("rustfs container start failed ({err}); retrying");
                        tokio::time::sleep(Duration::from_secs(2)).await;
                    }
                    Err(err) => panic!("start rustfs (is Docker running?): {err}"),
                }
            };
            let port = container
                .get_host_port_ipv4(9000.tcp())
                .await
                .expect("mapped port");
            let server = Server {
                container,
                endpoint: format!("http://127.0.0.1:{port}"),
            };
            sweep_buckets(&server).await;
            server
        })
        .await
}

/// The creation time of a bucket this suite named (`t-<secs>-<uuid simple>`), and `None` for any
/// other name, so the sweep never touches a bucket it did not create.
fn bucket_created_at(name: &str) -> Option<u64> {
    let (secs, id) = name.strip_prefix(BUCKET_PREFIX)?.split_once('-')?;
    Uuid::try_parse(id).ok()?;
    secs.parse().ok()
}

/// Empties and removes the buckets that earlier runs left behind. Waits for the server first,
/// since a reused container may still be starting.
async fn sweep_buckets(server: &Server) {
    let mut listing = None;
    for _ in 0..60 {
        if let Some((200, body)) =
            try_signed_curl(&server.container, &["http://127.0.0.1:9000/"]).await
            && body.contains("<ListAllMyBucketsResult")
        {
            listing = Some(body);
            break;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    let listing = listing.expect("rustfs never listed its buckets");
    let cutoff = unix_secs().saturating_sub(STALE_AFTER.as_secs());
    let stale = listing
        .split("<Name>")
        .skip(1)
        .filter_map(|rest| rest.split_once("</Name>").map(|(name, _)| name))
        .filter(|name| bucket_created_at(name).is_some_and(|created| created < cutoff));
    for bucket in stale {
        let client = object_store::aws::AmazonS3Builder::new()
            .with_region("us-east-1")
            .with_bucket_name(bucket)
            .with_access_key_id(ACCESS)
            .with_secret_access_key(SECRET)
            .with_endpoint(&server.endpoint)
            .with_allow_http(true)
            .build()
            .expect("sweep client");
        let keys = client.list(None).map_ok(|meta| meta.location).boxed();
        // Best effort: a bucket that cannot be emptied now is retried by the next run's sweep.
        let failed = client
            .delete_stream(keys)
            .filter(|result| futures::future::ready(result.is_err()))
            .count()
            .await;
        if failed > 0 {
            eprintln!("sweep: {failed} keys of {bucket} not deleted");
            continue;
        }
        let url = format!("http://127.0.0.1:9000/{bucket}");
        let (code, body) = signed_curl(&server.container, &["-X", "DELETE", &url]).await;
        if code != 204 {
            eprintln!("sweep: bucket {bucket} not removed ({code}): {body}");
        }
    }
}

/// A fresh bucket on the shared server, created once the server answers.
async fn s3_store(prefix: Option<&str>) -> (ObjectBlobStore, String) {
    let server = server().await;
    let bucket = format!("{BUCKET_PREFIX}{}-{}", unix_secs(), Uuid::new_v4().simple());
    let url = format!("http://127.0.0.1:9000/{bucket}");
    let mut created = false;
    for _ in 0..60 {
        if let Some((200, _)) = try_signed_curl(&server.container, &["-X", "PUT", &url]).await {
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
    (ObjectBlobStore::s3(&settings).expect("client"), bucket)
}

fn key(value: &str) -> BlobKey {
    BlobKey::new(value).expect("test key is valid")
}

mod s3 {
    tabula_testkit::blob_store_conformance!(super::s3_store(None).await);
}

mod s3_under_a_prefix {
    tabula_testkit::blob_store_conformance!(super::s3_store(Some("tenant-a")).await);
}

/// The multipart uploads open in `bucket`, from a listing that must succeed: an error page has
/// no `<UploadId>` either, and must not pass for an empty bucket.
async fn open_uploads(bucket: &str) -> usize {
    let server = server().await;
    let url = format!("http://127.0.0.1:9000/{bucket}?uploads");
    let (code, body) = signed_curl(&server.container, &[&url]).await;
    assert_eq!(code, 200, "multipart listing failed: {body}");
    assert!(
        body.contains("<ListMultipartUploadsResult"),
        "not a multipart listing: {body}"
    );
    body.matches("<UploadId>").count()
}

/// Pins the abandoned multipart upload: a stream that fails after the first part has gone up
/// must abort the upload, or its parts (subject data, invisible to listings and billed) stay in
/// the bucket until a lifecycle rule happens to remove them.
#[tokio::test]
async fn a_failed_multipart_upload_leaves_no_parts() {
    let (store, bucket) = s3_store(None).await;
    let k = key("jobs/failed/abandoned");
    // The error is held back until the upload shows in the bucket's listing, so the test
    // exercises the abort and not a failure to start the upload at all.
    // The listing runs beside the upload, not inside the stream: a `ByteStream` must be `Sync`,
    // and the exec future is not.
    let (seen, upload_open) = tokio::sync::oneshot::channel();
    let watch = async {
        for _ in 0..100 {
            if open_uploads(&bucket).await > 0 {
                let _ = seen.send(());
                return true;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        false
    };
    let started = async move {
        upload_open
            .await
            .expect("the multipart upload never started");
        Err(std::io::Error::other("dropped"))
    };
    let failing: ByteStream = Box::pin(
        stream::iter(vec![Ok(Bytes::from(pattern(3 * MULTIPART_BYTES)))])
            .chain(stream::once(started)),
    );
    let (put, started) = tokio::join!(store.put_stream(&k, failing), watch);
    assert!(started, "the multipart upload never started: {put:?}");
    assert!(put.is_err());
    assert_eq!(store.head(&k).await.expect("head"), None);
    assert_eq!(open_uploads(&bucket).await, 0, "multipart upload left open");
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
