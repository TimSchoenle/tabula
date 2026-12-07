//! Settings for an S3-compatible bucket.

use object_store::aws::AmazonS3Builder;
use secrecy::{ExposeSecret as _, SecretString};
use tabula_core::{BlobError, BlobKey};

use crate::object::{ObjectBlobStore, backend};

/// Where an S3 [`ObjectBlobStore`] keeps its objects, and the credentials it signs requests with.
///
/// With the `serde` feature it reads from configuration. The credentials are never written back
/// out: serializing skips them.
#[derive(Clone, Debug)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct S3Settings {
    /// Base URL of the service, such as `https://s3.eu-central-1.amazonaws.com` or
    /// `http://rustfs:9000`; such a service root needs `path_style`, and without it the endpoint
    /// must be the bucket's own URL. `None` uses AWS's endpoint for the region. Plain `http://`
    /// is accepted only when spelled out here.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(feature = "describe", config(scalar_from = "terrace_scalars::UrlText"))]
    pub endpoint: Option<String>,
    /// Signing region.
    pub region: String,
    /// Bucket every object goes into. It must exist.
    pub bucket: String,
    /// Addresses the bucket in the path (`endpoint/bucket/key`) instead of the host name.
    /// Required when `endpoint` is a service root, as with most self-hosted servers.
    #[cfg_attr(feature = "serde", serde(default))]
    pub path_style: bool,
    /// Access key id.
    #[cfg_attr(feature = "serde", serde(skip_serializing))]
    #[cfg_attr(feature = "describe", config(secret))]
    pub access_key_id: SecretString,
    /// Secret access key.
    #[cfg_attr(feature = "serde", serde(skip_serializing))]
    #[cfg_attr(feature = "describe", config(secret))]
    pub secret_access_key: SecretString,
    /// Key prefix every object is stored under, so one bucket can hold several stores.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "tabula_core::config::BlobKeyText")
    )]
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

impl ObjectBlobStore {
    /// A store in the S3-compatible bucket `settings` names. Makes no request, so a wrong bucket
    /// or credential shows up on the first operation. It presigns URLs with the same credentials.
    ///
    /// # Errors
    /// [`BlobError::Backend`] for settings the client refuses, such as a malformed endpoint.
    pub fn s3(settings: &S3Settings) -> Result<Self, BlobError> {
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
        let client = builder.build().map_err(backend)?;
        Ok(Self::signing(client, settings.prefix.clone()))
    }
}
