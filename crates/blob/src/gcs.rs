//! Settings for a Google Cloud Storage bucket.

use std::sync::Arc;

use object_store::gcp::GoogleCloudStorageBuilder;
use secrecy::{ExposeSecret as _, SecretString};
use tabula_core::{BlobError, BlobKey};

use crate::object::{ObjectBlobStore, backend};

/// Where a GCS [`ObjectBlobStore`] keeps its objects, and how it authenticates.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct GcsSettings {
    /// Bucket every object goes into. It must exist.
    pub bucket: String,
    /// A service account key, the JSON document itself, which also signs presigned URLs. `None`
    /// uses application default credentials: the file `GOOGLE_APPLICATION_CREDENTIALS` names,
    /// then gcloud's well-known file, then the metadata server. Those cannot be checked to sign
    /// URLs at startup, so a store without a key offers no presigning.
    pub service_account_key: Option<SecretString>,
    /// Key prefix every object is stored under, so one bucket can hold several stores.
    pub prefix: Option<BlobKey>,
}

impl GcsSettings {
    /// Settings for `bucket` with application default credentials and no prefix.
    #[must_use]
    pub fn new(bucket: impl Into<String>) -> Self {
        Self {
            bucket: bucket.into(),
            service_account_key: None,
            prefix: None,
        }
    }

    /// The same settings authenticating with the service account key `key` (its JSON).
    #[must_use]
    pub fn with_service_account_key(mut self, key: SecretString) -> Self {
        self.service_account_key = Some(key);
        self
    }

    /// The same settings with every key stored under `prefix`.
    #[must_use]
    pub fn with_prefix(mut self, prefix: BlobKey) -> Self {
        self.prefix = Some(prefix);
        self
    }
}

impl ObjectBlobStore {
    /// A store in the GCS bucket `settings` names. Makes no request, so a wrong bucket or
    /// credential shows up on the first operation. It presigns URLs only with a service account
    /// key, which signs locally.
    ///
    /// # Errors
    /// [`BlobError::Backend`] for settings the client refuses, such as a malformed key.
    pub fn gcs(settings: &GcsSettings) -> Result<Self, BlobError> {
        let builder = GoogleCloudStorageBuilder::new().with_bucket_name(&settings.bucket);
        if let Some(key) = &settings.service_account_key {
            // The one place the key leaves its wrapper: the client keeps it to sign requests.
            let client = builder
                .with_service_account_key(key.expose_secret())
                .build()
                .map_err(backend)?;
            return Ok(Self::signing(client, settings.prefix.clone()));
        }
        // The builder itself reads only gcloud's well-known file and the metadata server.
        let builder = match std::env::var("GOOGLE_APPLICATION_CREDENTIALS") {
            Ok(path) if !path.is_empty() => builder.with_application_credentials(path),
            _ => builder,
        };
        let client = builder.build().map_err(backend)?;
        Ok(Self::new(Arc::new(client), settings.prefix.clone()))
    }
}
