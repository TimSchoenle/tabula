//! tabula as a service: the task API remote workers in any language claim their sections' work
//! from, and the checks on who may call it.
//!
//! [`TaskApi`] implements `tabula.task.v1.TaskService` (see `tabula-proto`) over the engine's
//! stores: a claim through it is a claim in the [`tabula_core::JobStore`], under the same
//! leases, retries and deferrals as an embedded worker's. Remote sections register in the
//! [`tabula_core::SectionCatalog`] and are claimed under their class `svc.<name>`.
//!
//! Callers present a bearer token. [`JwtAuthenticator`] checks it against the issuer's keys
//! (a Kubernetes cluster's ServiceAccount issuer, or any OIDC provider);
//! [`TokenReviewAuthenticator`] asks the Kubernetes API server instead; and
//! [`FallbackAuthenticator`] uses the second when the first cannot check a token at all. The
//! verified [`Principal`] must have a [`Scope`]: the sections it serves and the tenants whose
//! restrictions it may watch.
//!
//! Replicas share the database, the blob stores and the [`GrantKey`], and nothing else: lease
//! tokens carry the claim's context sealed under that key, so every replica must hold the same
//! one to accept another's tokens, and the rows of an extract are stored batch by batch and
//! joined into the part when the task completes.

mod auth;
mod convert;
mod engine;
mod grant;
mod host;
mod jwks;
mod remote;
mod service;
mod token_review;
mod trace;
mod upload;

pub use auth::{AuthError, Authenticator, FallbackAuthenticator, Principal, Scope, Scopes, bearer};
pub use engine::{ArchiveFinisher, Engine, EngineConfig, EngineError, EngineParts};
pub use grant::GrantKey;
pub use host::{HostAuthenticate, REGION_HEADER, SUBJECT_HEADER, TENANT_HEADER};
pub use jwks::{HttpJwks, JwksSource, JwtAuthenticator, JwtPolicy, StaticJwks};
pub use remote::{CatalogRegistries, catalog_registries};
pub use service::{TaskApi, TaskApiConfig, TaskApiParts};
pub use token_review::{IN_CLUSTER_API, IN_CLUSTER_CA, IN_CLUSTER_TOKEN, TokenReviewAuthenticator};
pub use trace::{TraceContext, TraceContextLayer};
pub use upload::UploadLimits;
