//! One blob store as configuration names it (`serde` feature).

use std::io;
use std::path::PathBuf;
use std::sync::Arc;

use tabula_core::{BlobError, BlobStore, KeyFanout};

use crate::FsBlobStore;

/// Which kind of store [`BlobStoreSettings`] opens.
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub enum Backend {
    /// [`FsBlobStore`] under `root`.
    Filesystem,
    /// An S3-compatible bucket (`s3` feature), from `s3`.
    S3,
    /// A Google Cloud Storage bucket (`gcs` feature), from `gcs`.
    Gcs,
    /// An Azure Blob Storage container (`azure` feature), from `azure`.
    Azure,
}

/// Whether the opened store will be written to.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    /// Workers and sweepers: the store may create its root and clean up after crashed writes.
    ReadWrite,
    /// A process that only serves downloads, perhaps from a read-only mount: a filesystem store
    /// creates and deletes nothing when it opens. Object stores open the same way either way.
    ReadOnly,
}

/// One blob store: its backend and that backend's settings, as a host's configuration holds
/// them.
///
/// The settings of the selected backend must be present; the others are ignored. Only the
/// backends whose features are compiled in can be opened. Several stores (see
/// [`tabula_core::BlobStores`]) are a map of these in the host's configuration, keyed by store id.
///
/// Read through serde, it is not checked until [`validate`](Self::validate) or
/// [`open`](Self::open).
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct BlobStoreSettings {
    /// The kind of store.
    #[cfg_attr(feature = "describe", config(values))]
    pub backend: Backend,
    /// Directory of a `filesystem` store, owned by the engine alone.
    #[serde(default)]
    pub root: Option<PathBuf>,
    /// Bucket of an `s3` store.
    #[cfg(feature = "s3")]
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(nested))]
    pub s3: Option<crate::S3Settings>,
    /// Bucket of a `gcs` store.
    #[cfg(feature = "gcs")]
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(nested))]
    pub gcs: Option<crate::GcsSettings>,
    /// Container of an `azure` store.
    #[cfg(feature = "azure")]
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(nested))]
    pub azure: Option<crate::AzureSettings>,
    /// Spread keys over 256 two-hex-digit prefixes ([`tabula_core::KeyFanout`]), for object
    /// stores that limit the request rate per prefix. Set it only on an empty store: blobs
    /// written without it are not found with it, and the other way round.
    #[serde(default)]
    pub fanout: bool,
}

/// Error returned when [`BlobStoreSettings`] cannot open a store.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum OpenBlobStoreError {
    /// The selected backend's settings are missing.
    #[error("the {backend:?} backend needs `{field}`")]
    Missing {
        /// The selected backend.
        backend: Backend,
        /// The key that must be set.
        field: &'static str,
    },
    /// The selected backend's feature is not compiled into this build.
    #[error("the {0:?} backend is not compiled in: enable tabula-blob's matching feature")]
    NotCompiled(Backend),
    /// The filesystem store's directory could not be opened.
    #[error("cannot open the blob directory: {0}")]
    Io(#[from] io::Error),
    /// The object-storage client refused the settings.
    #[error(transparent)]
    Backend(#[from] BlobError),
}

impl BlobStoreSettings {
    /// A filesystem store under `root`.
    #[must_use]
    pub fn filesystem(root: impl Into<PathBuf>) -> Self {
        Self {
            backend: Backend::Filesystem,
            root: Some(root.into()),
            #[cfg(feature = "s3")]
            s3: None,
            #[cfg(feature = "gcs")]
            gcs: None,
            #[cfg(feature = "azure")]
            azure: None,
            fanout: false,
        }
    }

    /// The same store, with [`fanout`](Self::fanout) set to `fanout`.
    #[must_use]
    pub fn with_fanout(mut self, fanout: bool) -> Self {
        self.fanout = fanout;
        self
    }

    /// Checks that the selected backend is compiled in and has its settings, without opening
    /// anything.
    ///
    /// # Errors
    /// [`OpenBlobStoreError::NotCompiled`] or [`OpenBlobStoreError::Missing`].
    pub fn validate(&self) -> Result<(), OpenBlobStoreError> {
        let missing = |field| OpenBlobStoreError::Missing {
            backend: self.backend,
            field,
        };
        match self.backend {
            Backend::Filesystem => self
                .root
                .as_ref()
                .map(|_| ())
                .ok_or_else(|| missing("root")),
            #[cfg(feature = "s3")]
            Backend::S3 => self.s3.as_ref().map(|_| ()).ok_or_else(|| missing("s3")),
            #[cfg(feature = "gcs")]
            Backend::Gcs => self.gcs.as_ref().map(|_| ()).ok_or_else(|| missing("gcs")),
            #[cfg(feature = "azure")]
            Backend::Azure => self
                .azure
                .as_ref()
                .map(|_| ())
                .ok_or_else(|| missing("azure")),
            #[cfg(not(feature = "s3"))]
            Backend::S3 => Err(OpenBlobStoreError::NotCompiled(Backend::S3)),
            #[cfg(not(feature = "gcs"))]
            Backend::Gcs => Err(OpenBlobStoreError::NotCompiled(Backend::Gcs)),
            #[cfg(not(feature = "azure"))]
            Backend::Azure => Err(OpenBlobStoreError::NotCompiled(Backend::Azure)),
        }
    }

    /// Opens the store. An object store makes no request here, so a wrong bucket or credential
    /// shows up on the first operation.
    ///
    /// # Errors
    /// Those of [`validate`](Self::validate); [`OpenBlobStoreError::Io`] when the filesystem
    /// directory cannot be created or resolved; [`OpenBlobStoreError::Backend`] when the client
    /// refuses the settings.
    pub fn open(&self, access: Access) -> Result<Arc<dyn BlobStore>, OpenBlobStoreError> {
        let store = self.open_backend(access)?;
        Ok(if self.fanout {
            Arc::new(KeyFanout::new(store))
        } else {
            store
        })
    }

    fn open_backend(&self, access: Access) -> Result<Arc<dyn BlobStore>, OpenBlobStoreError> {
        self.validate()?;
        match self.backend {
            Backend::Filesystem => {
                let root = self.root.as_deref().ok_or(OpenBlobStoreError::Missing {
                    backend: Backend::Filesystem,
                    field: "root",
                })?;
                let store = match access {
                    Access::ReadWrite => FsBlobStore::new(root)?,
                    Access::ReadOnly => FsBlobStore::open_read_only(root)?,
                };
                Ok(Arc::new(store))
            }
            #[cfg(feature = "s3")]
            Backend::S3 => {
                let settings = self.s3.as_ref().ok_or(OpenBlobStoreError::Missing {
                    backend: Backend::S3,
                    field: "s3",
                })?;
                Ok(Arc::new(crate::ObjectBlobStore::s3(settings)?))
            }
            #[cfg(feature = "gcs")]
            Backend::Gcs => {
                let settings = self.gcs.as_ref().ok_or(OpenBlobStoreError::Missing {
                    backend: Backend::Gcs,
                    field: "gcs",
                })?;
                Ok(Arc::new(crate::ObjectBlobStore::gcs(settings)?))
            }
            #[cfg(feature = "azure")]
            Backend::Azure => {
                let settings = self.azure.as_ref().ok_or(OpenBlobStoreError::Missing {
                    backend: Backend::Azure,
                    field: "azure",
                })?;
                Ok(Arc::new(crate::ObjectBlobStore::azure(settings)?))
            }
            #[cfg(not(feature = "s3"))]
            Backend::S3 => Err(OpenBlobStoreError::NotCompiled(Backend::S3)),
            #[cfg(not(feature = "gcs"))]
            Backend::Gcs => Err(OpenBlobStoreError::NotCompiled(Backend::Gcs)),
            #[cfg(not(feature = "azure"))]
            Backend::Azure => Err(OpenBlobStoreError::NotCompiled(Backend::Azure)),
        }
    }
}
