//! The host's say over what a caller may do, and its record of what was done.

use std::fmt;

use async_trait::async_trait;
use axum::response::{IntoResponse, Response};
use http::request::Parts;
use tabula_core::{JobId, SubjectRef};
use time::OffsetDateTime;

use crate::auth::Caller;

/// An operation the router is about to perform for an authenticated caller.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Operation {
    /// `POST /exports`.
    RequestExport,
    /// `GET /requests`.
    ListRequests,
    /// `GET /requests/{job}`.
    ReadRequest(JobId),
    /// `DELETE /requests/{job}`: cancels an export, or purges the volumes of one that ended.
    CancelRequest(JobId),
    /// `POST /requests/{job}/volumes/{volume}/tickets`.
    MintTicket {
        /// The export.
        job: JobId,
        /// The volume's number.
        volume: u32,
    },
    /// `GET /downloads/{ticket}`, asked only when [`Authorize::asks_about_downloads`], once the
    /// ticket is redeemed and before the volume is opened. The caller is the ticket's subject,
    /// with no region: no [`crate::Authenticate`] runs for a download. A refusal gives the
    /// download back, though not the ticket, and answers the host's response.
    Download {
        /// The export.
        job: JobId,
        /// The volume's number.
        volume: u32,
    },
}

/// The host's refusal of an operation, answered as it is with `Cache-Control: no-store` added.
///
/// The host decides the status and body: `403` with its own problem document for a missing
/// step-up, `404` for a feature that is off, `429` for a rate limit.
pub struct Denied(pub(crate) Response);

/// Shows the status only: a host's refusal may carry a session cookie or other secret header.
impl fmt::Debug for Denied {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("Denied").field(&self.0.status()).finish()
    }
}

impl Denied {
    /// A refusal answered with `response`.
    pub fn new(response: impl IntoResponse) -> Self {
        Self(response.into_response())
    }
}

/// The host's authorisation, asked after authentication and before the router reads or
/// changes anything.
///
/// A job named in the operation is the one in the path: it may not exist or belong to another
/// subject, which the router checks afterwards and answers with `404`. A host that turns on
/// [`asks_about_downloads`](Self::asks_about_downloads) is also asked [`Operation::Download`]
/// once a ticket is redeemed, so it can refuse a subject suspended after the ticket was minted.
#[async_trait]
pub trait Authorize: Send + Sync {
    /// Lets `caller` perform `operation`, or refuses it.
    ///
    /// # Errors
    /// [`Denied`] with the response to answer instead.
    async fn authorize(
        &self,
        caller: &Caller,
        operation: Operation,
        parts: &Parts,
    ) -> Result<(), Denied>;

    /// Whether downloads are asked about as [`Operation::Download`].
    ///
    /// Off by default, as in 1.1, where the ticket alone authorised a download: a policy written
    /// for 1.1 may refuse operations it does not know, and a download carries no session. The
    /// answer must come within [`crate::RequestPolicy::download_check_timeout`].
    fn asks_about_downloads(&self) -> bool {
        false
    }
}

/// Something the router did for a caller, reported to the host's [`Audit`].
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum RequestEvent {
    /// An export was requested; `created` is false when the one in progress was returned.
    ExportRequested {
        /// The subject.
        subject: SubjectRef,
        /// The export.
        job: JobId,
        /// Whether this request created it.
        created: bool,
    },
    /// An export was cancelled, or had already ended.
    ExportCancelled {
        /// The subject.
        subject: SubjectRef,
        /// The export.
        job: JobId,
    },
    /// A download ticket was minted.
    TicketMinted {
        /// The subject.
        subject: SubjectRef,
        /// The export.
        job: JobId,
        /// The volume's number.
        volume: u32,
        /// When the ticket stops being redeemable.
        expires_at: OffsetDateTime,
    },
    /// A ticket was redeemed and the volume opened; it is streamed or redirected to next.
    Downloaded {
        /// The subject the ticket was minted for.
        subject: SubjectRef,
        /// The export.
        job: JobId,
        /// The volume's number.
        volume: u32,
    },
    /// The volumes of an ended export were purged at the subject's request, after its
    /// [`ExportCancelled`](Self::ExportCancelled).
    VolumesPurged {
        /// The subject.
        subject: SubjectRef,
        /// The export.
        job: JobId,
        /// How many volumes were purged; at least one.
        volumes: u64,
    },
}

/// The host's record of what callers did, for its own audit log next to tabula's job trail.
///
/// Called after the change is stored and before the response is sent; the response waits for
/// it. It cannot fail the request, which already took effect: an implementation logs its own
/// failures.
#[async_trait]
pub trait Audit: Send + Sync {
    /// Records `event`, with the head of the request that caused it.
    async fn record(&self, event: RequestEvent, parts: &Parts);
}

/// Allows every operation.
pub(crate) struct AllowAll;

#[async_trait]
impl Authorize for AllowAll {
    async fn authorize(&self, _: &Caller, _: Operation, _: &Parts) -> Result<(), Denied> {
        Ok(())
    }
}

/// Records nothing.
pub(crate) struct NoAudit;

#[async_trait]
impl Audit for NoAudit {
    async fn record(&self, _: RequestEvent, _: &Parts) {}
}
