//! The `BlobStore` contract on the backends that need no server: the filesystem store and, with
//! the `object` feature, `ObjectBlobStore` over `object_store`'s in-memory store. The S3 server
//! run is in `conformance.rs`. With a cloud feature, presigning is checked too: signing is local.

use uuid::Uuid;

struct Scratch(std::path::PathBuf);

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn fs_store() -> (tabula_blob::FsBlobStore, Scratch) {
    let dir = std::env::temp_dir().join(format!("tabula-blob-conformance-{}", Uuid::new_v4()));
    let store = tabula_blob::FsBlobStore::new(&dir).expect("fs store");
    (store, Scratch(dir))
}

mod fs {
    tabula_testkit::blob_store_conformance!(super::fs_store());
}

#[cfg(feature = "object")]
mod object {
    use std::sync::Arc;

    use tabula_blob::ObjectBlobStore;
    use tabula_blob::object_store::memory::InMemory;
    use tabula_core::{BlobKey, BlobStore as _};

    fn in_memory(prefix: Option<&str>) -> (ObjectBlobStore, ()) {
        let prefix = prefix.map(|p| BlobKey::new(p).expect("prefix"));
        (ObjectBlobStore::new(Arc::new(InMemory::new()), prefix), ())
    }

    mod unprefixed {
        tabula_testkit::blob_store_conformance!(super::in_memory(None));
    }

    mod under_a_prefix {
        tabula_testkit::blob_store_conformance!(super::in_memory(Some("tenant-a")));
    }

    /// Two stores under different prefixes of one bucket see only their own blobs.
    #[tokio::test]
    async fn prefixes_keep_stores_apart() {
        let bucket: Arc<InMemory> = Arc::new(InMemory::new());
        let store = |prefix: &str| {
            ObjectBlobStore::new(bucket.clone(), Some(BlobKey::new(prefix).expect("prefix")))
        };
        let (a, b) = (store("a"), store("b"));
        let k = BlobKey::new("jobs/x").expect("key");
        a.put_stream(&k, tabula_testkit::blobs::body(b"1"))
            .await
            .expect("put");
        assert!(a.head(&k).await.expect("head").is_some());
        assert_eq!(b.head(&k).await.expect("head"), None);
        assert_eq!(
            b.delete_prefix(&BlobKey::new("jobs").expect("key"))
                .await
                .expect("delete"),
            0
        );
        assert!(a.head(&k).await.expect("head").is_some());
    }

    /// Without a signer the store offers no presigning, rather than failing per request.
    #[test]
    fn a_store_without_a_signer_cannot_presign() {
        assert!(in_memory(None).0.presigner().is_none());
    }
}

#[cfg(feature = "s3")]
mod presign_s3 {
    use std::time::Duration;

    use secrecy::{ExposeSecret as _, SecretString};
    use tabula_blob::{ObjectBlobStore, S3Settings};
    use tabula_core::{BlobKey, BlobStore as _, PresignOptions};

    #[tokio::test]
    async fn an_s3_url_is_signed_for_the_prefixed_key_and_expires() {
        let settings = S3Settings::new(
            "eu-central-1",
            "exports",
            SecretString::from("AKIDEXAMPLE"),
            SecretString::from("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
        )
        .with_endpoint("https://s3.example.test")
        .with_path_style(true)
        .with_prefix(BlobKey::new("tenant-a").expect("prefix"));
        let store = ObjectBlobStore::s3(&settings).expect("client");
        let url = store
            .presigner()
            .expect("an S3 store presigns")
            .presign_get(
                &BlobKey::new("jobs/j/archive/l/volume-001.zip").expect("key"),
                PresignOptions::new(Duration::from_secs(300)),
            )
            .await
            .expect("signed");
        let url = url.expose_secret();
        assert!(
            url.starts_with(
                "https://s3.example.test/exports/tenant-a/jobs/j/archive/l/volume-001.zip?"
            ),
            "{url}"
        );
        assert!(url.contains("X-Amz-Expires=300"), "{url}");
        assert!(url.contains("X-Amz-Signature="), "{url}");
        assert!(
            !url.contains("wJalrXUtnFEMI"),
            "the secret must not appear in the URL"
        );
    }

    /// The file name is a signed response override: S3 serves the attachment under it, and a
    /// URL with the parameter changed or removed no longer verifies.
    #[tokio::test]
    async fn a_download_name_is_signed_into_the_url() {
        let settings = S3Settings::new(
            "eu-central-1",
            "exports",
            SecretString::from("AKIDEXAMPLE"),
            SecretString::from("wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY"),
        )
        .with_endpoint("https://s3.example.test")
        .with_path_style(true);
        let store = ObjectBlobStore::s3(&settings).expect("client");
        let options = PresignOptions::new(Duration::from_secs(300))
            .with_download_name("acme-export-001.zip")
            .expect("name");
        let url = store
            .presigner()
            .expect("an S3 store presigns")
            .presign_get(
                &BlobKey::new("jobs/j/volume-001.zip").expect("key"),
                options,
            )
            .await
            .expect("signed");
        let url = url.expose_secret();
        assert!(
            url.contains(
                "response-content-disposition=attachment%3B%20filename%3D%22acme-export-001.zip%22"
            ),
            "{url}"
        );
        assert!(url.contains("X-Amz-SignedHeaders=host"), "{url}");
    }
}

#[cfg(feature = "azure")]
mod presign_azure {
    use std::time::Duration;

    use secrecy::{ExposeSecret as _, SecretString};
    use tabula_blob::{AzureSettings, ObjectBlobStore};
    use tabula_core::{BlobKey, BlobStore as _, PresignOptions};

    #[tokio::test]
    async fn an_azure_url_carries_a_service_sas() {
        // Any base64 value is a well-formed account key; this one signs nothing real.
        let key = SecretString::from("dGFidWxhLWNvbmZvcm1hbmNlLWtleS0wMTIzNDU2Nzg5");
        let settings = AzureSettings::new("account", "exports", key)
            .with_prefix(BlobKey::new("tenant-a").expect("prefix"));
        let store = ObjectBlobStore::azure(&settings).expect("client");
        let url = store
            .presigner()
            .expect("an Azure store presigns")
            .presign_get(
                &BlobKey::new("jobs/j/volume").expect("key"),
                PresignOptions::new(Duration::from_secs(300)),
            )
            .await
            .expect("signed");
        let url = url.expose_secret();
        assert!(
            url.starts_with(
                "https://account.blob.core.windows.net/exports/tenant-a/jobs/j/volume?"
            ),
            "{url}"
        );
        assert!(url.contains("sig="), "{url}");
    }

    /// Azure's SAS signer cannot bind a response override here, so the URL is signed without
    /// the file name rather than refused.
    #[tokio::test]
    async fn a_download_name_is_dropped_rather_than_failing_the_signature() {
        let key = SecretString::from("dGFidWxhLWNvbmZvcm1hbmNlLWtleS0wMTIzNDU2Nzg5");
        let store =
            ObjectBlobStore::azure(&AzureSettings::new("account", "exports", key)).expect("client");
        let options = PresignOptions::new(Duration::from_secs(300))
            .with_download_name("acme-export-001.zip")
            .expect("name");
        let url = store
            .presigner()
            .expect("an Azure store presigns")
            .presign_get(&BlobKey::new("jobs/j/volume").expect("key"), options)
            .await
            .expect("signed");
        let url = url.expose_secret();
        assert!(url.contains("sig="), "{url}");
        assert!(!url.contains("acme-export"), "{url}");
    }
}
