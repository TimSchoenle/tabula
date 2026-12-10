//! Who is calling: the host's authentication, behind one trait.

use async_trait::async_trait;
use http::request::Parts;
use tabula_core::{Region, SubjectRef};

/// The authenticated caller of a request: the subject it acts for, and the region new jobs for
/// that subject are placed in.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Caller {
    /// The data subject, in its tenant.
    pub subject: SubjectRef,
    /// Where the subject's blobs are kept (`NewJob::region`); `None` leaves it to the default
    /// placement.
    pub region: Option<Region>,
}

impl Caller {
    /// A caller acting for `subject`, with no region: its jobs go to the default placement.
    #[must_use]
    pub const fn new(subject: SubjectRef) -> Self {
        Self {
            subject,
            region: None,
        }
    }
}

/// Error returned by [`Authenticate::caller`] when a request carries no valid credentials. The
/// router answers `401` and says nothing more.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("the request is not authenticated")]
pub struct Unauthenticated;

/// The host's authentication: maps a request's head (session cookie, bearer token, mTLS
/// identity forwarded by a proxy) to the subject it acts for.
///
/// Called once per request, except for downloads, which the ticket alone authorises. An
/// implementation must never let one subject act for another: the router trusts the subject it
/// returns for every ownership check.
#[async_trait]
pub trait Authenticate: Send + Sync {
    /// The caller of the request with this head.
    ///
    /// # Errors
    /// [`Unauthenticated`] for missing, expired or invalid credentials.
    async fn caller(&self, parts: &Parts) -> Result<Caller, Unauthenticated>;
}
