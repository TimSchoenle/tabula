//! One blob store as configuration names it.
#![cfg(feature = "serde")]

use bytes::Bytes;
use futures::stream;
use tabula_blob::{Access, Backend, BlobStoreSettings, OpenBlobStoreError};
use tabula_core::BlobKey;

fn scratch() -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("tabula-settings-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("scratch dir");
    dir
}

#[tokio::test]
async fn a_filesystem_store_opens_read_write_and_read_only() {
    let root = scratch().join("blobs");
    let settings: BlobStoreSettings = serde_json::from_value(serde_json::json!({
        "backend": "filesystem",
        "root": root,
    }))
    .expect("reads");
    assert_eq!(settings.validate().ok(), Some(()));
    let key = BlobKey::new("a/b").expect("key");
    let writer = settings
        .open(Access::ReadWrite)
        .expect("opens and creates the root");
    writer
        .put_stream(
            &key,
            Box::pin(stream::iter([Ok(Bytes::from_static(b"hello"))])),
        )
        .await
        .expect("writes");
    let reader = settings.open(Access::ReadOnly).expect("opens read-only");
    assert!(reader.head(&key).await.expect("reads").is_some());
    std::fs::remove_dir_all(root.parent().expect("parent")).expect("cleanup");
}

#[test]
fn the_selected_backend_needs_its_settings() {
    let settings: BlobStoreSettings =
        serde_json::from_str(r#"{"backend":"filesystem"}"#).expect("reads");
    assert!(matches!(
        settings.validate(),
        Err(OpenBlobStoreError::Missing {
            backend: Backend::Filesystem,
            field: "root"
        })
    ));
    assert!(
        serde_json::from_str::<BlobStoreSettings>(r#"{"backend":"tape"}"#).is_err(),
        "an unknown backend is refused"
    );
    assert!(
        serde_json::from_str::<BlobStoreSettings>(r#"{"backend":"filesystem","rot":"/x"}"#)
            .is_err(),
        "an unknown key is refused"
    );
}

#[cfg(not(feature = "gcs"))]
#[test]
fn a_backend_not_compiled_in_is_refused_by_name() {
    let settings: BlobStoreSettings = serde_json::from_str(r#"{"backend":"gcs"}"#).expect("reads");
    assert!(matches!(
        settings.validate(),
        Err(OpenBlobStoreError::NotCompiled(Backend::Gcs))
    ));
}

#[cfg(feature = "s3")]
#[test]
fn s3_credentials_are_read_but_never_written() {
    let settings: BlobStoreSettings = serde_json::from_value(serde_json::json!({
        "backend": "s3",
        "s3": {
            "endpoint": "http://rustfs:9000",
            "region": "us-east-1",
            "bucket": "exports",
            "path_style": true,
            "access_key_id": "AKIAEXAMPLE",
            "secret_access_key": "very-secret",
            "prefix": "tabula",
        },
    }))
    .expect("reads");
    assert_eq!(settings.validate().ok(), Some(()));
    settings.open(Access::ReadWrite).expect("builds the client");
    let written = serde_json::to_string(&settings).expect("writes");
    assert!(
        !written.contains("AKIAEXAMPLE") && !written.contains("very-secret"),
        "{written}"
    );
    assert!(written.contains("exports"), "{written}");
}

/// `fanout` wraps the opened store: keys land under their hashed prefix on disk.
#[tokio::test]
async fn fanout_puts_keys_under_a_hashed_prefix() {
    let root = scratch().join("blobs");
    let settings: BlobStoreSettings = serde_json::from_value(serde_json::json!({
        "backend": "filesystem",
        "root": root,
        "fanout": true,
    }))
    .expect("reads");
    let store = settings.open(Access::ReadWrite).expect("opens");
    let key = BlobKey::new("jobs/j/part").expect("key");
    store
        .put_stream(&key, Box::pin(stream::iter([Ok(Bytes::from_static(b"x"))])))
        .await
        .expect("writes");
    let bucket = tabula_core::KeyFanout::bucket("jobs/j");
    assert!(root.join(bucket).join("jobs/j/part").is_file());
    assert!(!root.join("jobs").exists());
    assert!(store.head(&key).await.expect("reads").is_some());
    std::fs::remove_dir_all(root.parent().expect("parent")).expect("cleanup");
}
