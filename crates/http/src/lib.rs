//! HTTP helpers for sections whose data sits with a third-party processor (payment, email, CRM,
//! support desk): status mapping, `Retry-After`, pagination, a rate limiter, bounded retries and
//! erasure through the processor's API.
//!
//! Helpers, not a framework: the host still implements [`Section`](tabula_core::Section), and
//! [`Paginator::run`] is one line inside its `extract`. The host's HTTP client plugs in as a
//! [`Transport`], so authentication, TLS and proxies stay on its side; feature `reqwest` adds
//! `ReqwestTransport` for a host that already uses `reqwest`.
//!
//! An API response is a trust boundary. Every URL the API hands back is pinned to the configured
//! origin, bodies are read within a size limit, walks are bounded in pages and items, and error
//! messages name the section, method, path template and status only, never the resolved path,
//! its query or the body.

mod classify;
mod client;
pub mod erase;
pub mod metrics;
#[cfg(feature = "testing")]
pub mod mock;
mod page;
#[cfg(feature = "reqwest")]
mod reqwest_transport;
mod settings;
pub mod sources;
mod transport;
pub mod webhook;
mod windows;

pub use classify::{Endpoint, MAX_RETRY_AFTER, classify, retry_after};
pub use client::{ApiClient, ApiRequest, ApiResponse};
pub use erase::{ApiEraser, EraseShape, JobState};
pub use page::{Page, PageSource, Paginator};
#[cfg(feature = "reqwest")]
pub use reqwest_transport::ReqwestTransport;
pub use settings::{
    ApiSettings, DEFAULT_IDEMPOTENCY_HEADER, InvalidApiSettings, RateSettings, RetrySettings,
};
pub use transport::{BodyStream, Transport, TransportError, TransportErrorKind, full_body};
pub use webhook::{
    DispatchReport, InvalidWebhookSecret, InvalidWebhooks, WebhookDispatcher, WebhookEndpoint,
    WebhookPolicy, WebhookSecret,
};
pub use windows::{MAX_WINDOWS, Window, time_windows};

pub use http;
pub use url::Url;
