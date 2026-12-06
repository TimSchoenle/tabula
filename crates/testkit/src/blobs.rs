//! A conformance suite for [`BlobStore`] backends: the contract the worker, the sweeper and
//! assembly rely on, checked the same way on the filesystem store, every object store and the
//! in-memory store.
//!
//! Each check takes a fresh, empty store and panics with a message naming the broken rule.
//! [`blob_store_conformance!`](crate::blob_store_conformance) turns every check into a
//! `#[tokio::test]`; the calling crate needs `tokio` with the `macros` and `rt` features.
//!
//! ```ignore
//! tabula_testkit::blob_store_conformance!((tabula_testkit::memory::MemoryBlobStore::default(), ()));
//! tabula_testkit::blob_store_conformance!(scratch_store());
//! ```
//!
//! The argument evaluates to a pair: the store, and anything that must live as long as it (a
//! scratch directory's guard, say), or `()`.

#![expect(
    clippy::missing_panics_doc,
    reason = "every check panics on a broken rule, as the module docs say"
)]

use bytes::Bytes;
use futures::{StreamExt as _, TryStreamExt as _, stream};
use tabula_core::{BlobError, BlobKey, BlobStore, ByteStream};
use time::OffsetDateTime;

/// Larger than an object store's first part (8 MiB), so the multipart path runs.
pub const MULTIPART_BYTES: usize = 9 * 1024 * 1024;

fn key(value: &str) -> BlobKey {
    BlobKey::new(value).expect("test key is valid")
}

/// `bytes` as a stream of odd-sized chunks, so no backend can lean on chunk boundaries lining up
/// with anything.
pub fn body(bytes: &[u8]) -> ByteStream {
    let chunks: Vec<std::io::Result<Bytes>> = bytes
        .chunks(70_001)
        .map(|c| Ok(Bytes::copy_from_slice(c)))
        .collect();
    Box::pin(stream::iter(chunks))
}

/// `len` bytes of a pattern that repeats every 251 bytes, so a shifted range shows.
#[must_use]
pub fn pattern(len: usize) -> Vec<u8> {
    (0..len)
        .map(|i| u8::try_from(i % 251).unwrap_or(0))
        .collect()
}

/// Every chunk of `stream`, joined.
pub async fn read_all(stream: ByteStream) -> Vec<u8> {
    let chunks: Vec<Bytes> = stream.try_collect().await.expect("read");
    chunks.concat()
}

async fn list(store: &dyn BlobStore, prefix: &str, cutoff: OffsetDateTime) -> Vec<BlobKey> {
    store
        .list_before(&key(prefix), cutoff)
        .await
        .expect("list")
        .try_collect()
        .await
        .expect("keys")
}

/// A blob reads back as written, at every size, and a missing one is reported as missing.
pub async fn blobs_round_trip(store: &dyn BlobStore) {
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

/// A write replaces the blob under its key whole.
pub async fn a_write_replaces_the_blob(store: &dyn BlobStore) {
    let k = key("jobs/replace/blob");
    store
        .put_stream(&k, body(&pattern(100)))
        .await
        .expect("put");
    store.put_stream(&k, body(b"short")).await.expect("replace");
    assert_eq!(
        read_all(store.get_stream(&k).await.expect("get")).await,
        b"short"
    );
}

/// A range is cut at its bounds, clamped to the blob, and empty when there is nothing in it.
pub async fn ranges_are_clamped_to_the_blob(store: &dyn BlobStore) {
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

/// A prefix delete removes the key path and everything under it, and nothing beside it.
pub async fn a_prefix_delete_follows_key_paths(store: &dyn BlobStore) {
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

/// A listing stays under its prefix as a key path.
pub async fn a_listing_stays_under_its_prefix(store: &dyn BlobStore) {
    for name in ["jobs/a/x", "jobs/b/y", "jobsx/z", "other/w"] {
        store.put_stream(&key(name), body(b"1")).await.expect("put");
    }
    let mut listed = list(
        store,
        "jobs",
        OffsetDateTime::now_utc() + time::Duration::hours(1),
    )
    .await;
    listed.sort();
    assert_eq!(listed, vec![key("jobs/a/x"), key("jobs/b/y")]);
}

/// `list_before` is what the sweeps key on: a blob is listed only once it is older than the
/// cutoff.
pub async fn a_listing_honours_the_cutoff(store: &dyn BlobStore) {
    let k = key("cutoff/blob");
    store.put_stream(&k, body(b"1")).await.expect("put");
    let now = OffsetDateTime::now_utc();
    assert_eq!(
        list(store, "cutoff", now - time::Duration::hours(1)).await,
        Vec::<BlobKey>::new()
    );
    assert_eq!(
        list(store, "cutoff", now + time::Duration::hours(1)).await,
        vec![k]
    );
}

/// A write whose stream fails leaves no blob behind, small or multipart, and an earlier blob
/// under the key is either kept or gone, never half replaced.
pub async fn a_failed_write_leaves_no_blob(store: &dyn BlobStore) {
    for len in [10, MULTIPART_BYTES] {
        let k = key(&format!("jobs/failed/{len}"));
        let failing: ByteStream = Box::pin(
            stream::iter(vec![Ok(Bytes::from(pattern(len)))])
                .chain(stream::iter(vec![Err(std::io::Error::other("dropped"))])),
        );
        assert!(store.put_stream(&k, failing).await.is_err());
        assert_eq!(store.head(&k).await.expect("head"), None, "{len} bytes");
    }
}

/// Generates a `#[tokio::test]` per [`BlobStore`] check in [`blobs`](crate::blobs).
///
/// The argument is an expression, evaluated once per test, that yields a fresh, empty store
/// paired with whatever must outlive it (or `()`); it may `.await`.
#[macro_export]
macro_rules! blob_store_conformance {
    ($fresh:expr) => {
        $crate::blob_store_conformance!(@each $fresh;
            blobs_round_trip,
            a_write_replaces_the_blob,
            ranges_are_clamped_to_the_blob,
            a_prefix_delete_follows_key_paths,
            a_listing_stays_under_its_prefix,
            a_listing_honours_the_cutoff,
            a_failed_write_leaves_no_blob
        );
    };
    (@each $fresh:expr; $($check:ident),+ $(,)?) => {
        $(
            #[tokio::test]
            async fn $check() {
                let (store, _held) = $fresh;
                $crate::blobs::$check(&store).await;
            }
        )+
    };
}
