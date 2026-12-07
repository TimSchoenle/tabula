//! Settings for an Azure Blob Storage container.

use object_store::azure::MicrosoftAzureBuilder;
use secrecy::{ExposeSecret as _, SecretString};
use tabula_core::{BlobError, BlobKey};

use crate::object::{ObjectBlobStore, backend};

/// Where an Azure [`ObjectBlobStore`] keeps its objects, and the key it signs requests with.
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
pub struct AzureSettings {
    /// Storage account name.
    pub account: String,
    /// Container every object goes into. It must exist.
    pub container: String,
    /// The account's access key, which also signs presigned (SAS) URLs.
    #[cfg_attr(feature = "serde", serde(skip_serializing))]
    #[cfg_attr(feature = "describe", config(secret))]
    pub access_key: SecretString,
    /// Base URL of an account-addressed service, such as a sovereign cloud or a custom domain;
    /// containers are addressed directly under it. `None` uses
    /// `https://<account>.blob.core.windows.net`. Emulators that put the account in the path
    /// (Azurite) are not supported. Plain `http://` is accepted only when spelled out here.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(feature = "describe", config(scalar_from = "terrace_scalars::UrlText"))]
    pub endpoint: Option<String>,
    /// Key prefix every object is stored under, so one container can hold several stores.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "tabula_core::config::BlobKeyText")
    )]
    pub prefix: Option<BlobKey>,
}

impl AzureSettings {
    /// Settings for `container` in `account` with its access key, the public endpoint and no
    /// prefix.
    #[must_use]
    pub fn new(
        account: impl Into<String>,
        container: impl Into<String>,
        access_key: SecretString,
    ) -> Self {
        Self {
            account: account.into(),
            container: container.into(),
            access_key,
            endpoint: None,
            prefix: None,
        }
    }

    /// The same settings against `endpoint`.
    #[must_use]
    pub fn with_endpoint(mut self, endpoint: impl Into<String>) -> Self {
        self.endpoint = Some(endpoint.into());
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
    /// A store in the Azure container `settings` names. Makes no request, so a wrong container
    /// or key shows up on the first operation. It presigns URLs with the access key.
    ///
    /// # Errors
    /// [`BlobError::Backend`] for settings the client refuses, such as a malformed endpoint.
    pub fn azure(settings: &AzureSettings) -> Result<Self, BlobError> {
        // The one place the key leaves its wrapper: the client keeps it to sign requests.
        let mut builder = MicrosoftAzureBuilder::new()
            .with_account(&settings.account)
            .with_container_name(&settings.container)
            .with_access_key(settings.access_key.expose_secret());
        if let Some(endpoint) = &settings.endpoint {
            builder = builder
                .with_endpoint(endpoint.clone())
                .with_allow_http(endpoint.starts_with("http://"));
        }
        let client = builder.build().map_err(backend)?;
        Ok(Self::signing(client, settings.prefix.clone()))
    }
}
