//! An [axum](https://docs.rs/axum) router for data-subject requests, with its OpenAPI 3.1
//! description.
//!
//! [`RequestApi::router`] serves a subject's side of an export: request it, follow it, cancel it,
//! mint a download ticket for a volume and redeem it. The host mounts the router under a prefix
//! of its choosing, authenticates callers with its own [`Authenticate`], and runs the server.
//! An optional [`Authorize`] lets the host refuse an operation with its own answer (a missing
//! step-up, a feature that is off), and an optional [`Audit`] hears of every change made.
//! Erasures are followed but not requested here: an erasure is created in the host's own
//! transaction that freezes the subject.
//!
//! | Method | Path | |
//! |---|---|---|
//! | `POST` | `/exports` | Requests an export for the caller, or returns the one in progress. |
//! | `GET` | `/requests` | The caller's requests, newest first. |
//! | `GET` | `/requests/{job}` | One of the caller's requests, with its downloadable volumes. |
//! | `DELETE` | `/requests/{job}` | Cancels one of the caller's exports. |
//! | `POST` | `/requests/{job}/volumes/{volume}/tickets` | Mints a single-use download ticket. |
//! | `GET` | `/downloads/{ticket}` | Redeems a ticket: the volume, or a redirect to it. No caller. |
//! | `GET` | `/openapi.json` | This API's OpenAPI document. |
//!
//! Errors are `application/problem+json` (RFC 9457) and name no subject; store failures are
//! logged and answered with `503`.

mod auth;
mod error;
mod handlers;
mod policy;
mod views;

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::routing::{get, post};
use tabula_archive::Delivery;
use tabula_core::{BlobStores, Clock, JobStore, KeyProvider, TaskClass, TicketHasher, TicketStore};

pub use auth::{Authenticate, Caller, Unauthenticated};
pub use error::Problem;
pub use policy::{Audit, Authorize, Denied, Operation, RequestEvent};
pub use views::{ExportCreated, RequestList, RequestSummary, RequestView, TicketView, VolumeView};

/// Longest ticket lifetime [`RequestPolicy::ticket_ttl`] accepts.
pub const MAX_TICKET_TTL: Duration = Duration::from_hours(1);

/// The longest [`RequestPolicy::download_check_timeout`].
pub const MAX_DOWNLOAD_CHECK_TIMEOUT: Duration = Duration::from_secs(30);

/// How requests made through the router are created.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct RequestPolicy {
    /// The class the job's singleton tasks (plan, assemble, ...) run in.
    pub singleton_class: TaskClass,
    /// Attempts per task before it fails for good.
    pub max_attempts: u32,
    /// Queue priority of the jobs; lower runs first, as for `NewJob::priority`.
    pub priority: i32,
    /// Give each export the statutory one-month deadline (Art. 12(3)).
    pub statutory_deadline: bool,
    /// How long a minted ticket can be redeemed: 5 minutes by default, at most an hour.
    pub ticket_ttl: Duration,
    /// Show a failed request's error text to its subject, as `error`. Off by default: the text
    /// is whatever a section or the host recorded (up to 1 KiB) and may name internals.
    pub expose_failure_reason: bool,
    /// How long the host's [`Authorize`] may take to answer about a download before the download
    /// is given back and answered `503`: 10 seconds by default, at most
    /// [`MAX_DOWNLOAD_CHECK_TIMEOUT`].
    ///
    /// Keep it well inside the sweeper's drain: a volume whose last download is pending this
    /// answer can be purged once the drain passes, and a refund after that gives nothing back.
    pub download_check_timeout: Duration,
}

impl RequestPolicy {
    /// A policy running singleton tasks in `singleton_class`, with 5 attempts, priority 0, the
    /// statutory deadline, 5-minute tickets, failure reasons kept from the subject and 10
    /// seconds for the host's download check.
    #[must_use]
    pub const fn new(singleton_class: TaskClass) -> Self {
        Self {
            singleton_class,
            max_attempts: 5,
            priority: 0,
            statutory_deadline: true,
            ticket_ttl: Duration::from_mins(5),
            expose_failure_reason: false,
            download_check_timeout: Duration::from_secs(10),
        }
    }
}

/// Error returned by [`RequestApi::new`] for a policy the router will not serve.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidPolicy {
    /// The ticket lifetime is outside 1 second to [`MAX_TICKET_TTL`].
    #[error("a ticket lifetime is 1 second to 1 hour, not {0:?}")]
    TicketTtl(Duration),
    /// A job needs at least one attempt per task.
    #[error("a job needs at least one attempt per task")]
    NoAttempts,
    /// The download check timeout is zero or above [`MAX_DOWNLOAD_CHECK_TIMEOUT`].
    #[error("a download check timeout is above zero and at most 30 seconds, not {0:?}")]
    DownloadCheckTimeout(Duration),
}

/// What the router needs: the stores, the delivery set-up, the caller's authentication and the
/// policy for new requests. Cheap to clone; every handler shares one.
#[derive(Clone)]
pub struct RequestApi {
    pub(crate) jobs: Arc<dyn JobStore>,
    pub(crate) tickets: Arc<dyn TicketStore>,
    pub(crate) hasher: Arc<TicketHasher>,
    pub(crate) delivery: Delivery,
    pub(crate) blobs: Arc<BlobStores>,
    pub(crate) keys: Arc<dyn KeyProvider>,
    pub(crate) auth: Arc<dyn Authenticate>,
    pub(crate) authorize: Arc<dyn Authorize>,
    pub(crate) audit: Arc<dyn Audit>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) policy: RequestPolicy,
}

impl std::fmt::Debug for RequestApi {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestApi")
            .field("delivery", &self.delivery)
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

/// The stores a [`RequestApi`] reads and writes.
pub struct Stores {
    /// Jobs: created, read and cancelled.
    pub jobs: Arc<dyn JobStore>,
    /// Tickets and the volumes they open.
    pub tickets: Arc<dyn TicketStore>,
    /// The blob stores volumes are kept in.
    pub blobs: Arc<BlobStores>,
    /// The keys that open sealed volumes.
    pub keys: Arc<dyn KeyProvider>,
}

impl RequestApi {
    /// Checks `policy` and assembles the API.
    ///
    /// # Errors
    /// [`InvalidPolicy`] for a ticket lifetime outside 1 second to an hour, no attempts, or a
    /// download check timeout outside zero to 30 seconds.
    pub fn new(
        stores: Stores,
        hasher: TicketHasher,
        delivery: Delivery,
        auth: Arc<dyn Authenticate>,
        clock: Arc<dyn Clock>,
        policy: RequestPolicy,
    ) -> Result<Self, InvalidPolicy> {
        if policy.ticket_ttl < Duration::from_secs(1) || policy.ticket_ttl > MAX_TICKET_TTL {
            return Err(InvalidPolicy::TicketTtl(policy.ticket_ttl));
        }
        if policy.max_attempts == 0 {
            return Err(InvalidPolicy::NoAttempts);
        }
        if policy.download_check_timeout.is_zero()
            || policy.download_check_timeout > MAX_DOWNLOAD_CHECK_TIMEOUT
        {
            return Err(InvalidPolicy::DownloadCheckTimeout(
                policy.download_check_timeout,
            ));
        }
        Ok(Self {
            jobs: stores.jobs,
            tickets: stores.tickets,
            hasher: Arc::new(hasher),
            delivery,
            blobs: stores.blobs,
            keys: stores.keys,
            auth,
            authorize: Arc::new(policy::AllowAll),
            audit: Arc::new(policy::NoAudit),
            clock,
            policy,
        })
    }

    /// Asks `authorize` before every operation, and before a download when it
    /// [asks about downloads](Authorize::asks_about_downloads). Without it, every authenticated
    /// caller may perform every operation on its own requests.
    #[must_use]
    pub fn with_authorize(mut self, authorize: Arc<dyn Authorize>) -> Self {
        self.authorize = authorize;
        self
    }

    /// Reports every change made through the router to `audit`. Without it, nothing is reported
    /// beyond tabula's own job trail.
    #[must_use]
    pub fn with_audit(mut self, audit: Arc<dyn Audit>) -> Self {
        self.audit = audit;
        self
    }

    /// The router, for the host to nest under its own prefix and serve.
    pub fn router(self) -> Router {
        Router::new()
            .route("/exports", post(handlers::request_export))
            .route("/requests", get(handlers::list_requests))
            .route(
                "/requests/{job}",
                get(handlers::request_status).delete(handlers::cancel_request),
            )
            .route(
                "/requests/{job}/volumes/{volume}/tickets",
                post(handlers::mint_ticket),
            )
            .route("/downloads/{ticket}", get(handlers::download))
            .route("/openapi.json", get(handlers::openapi_document))
            .with_state(self)
    }

    /// This API's OpenAPI 3.1 description, with paths relative to where the router is mounted.
    #[must_use]
    pub fn openapi() -> utoipa::openapi::OpenApi {
        use utoipa::OpenApi as _;
        handlers::ApiDoc::openapi()
    }
}
