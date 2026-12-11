//! The JSON bodies the router answers with.

use serde::Serialize;
use time::OffsetDateTime;
use utoipa::ToSchema;
use uuid::Uuid;

/// One of the caller's requests.
#[derive(Clone, PartialEq, Eq, Serialize, ToSchema)]
#[non_exhaustive]
pub struct RequestView {
    /// The request's id.
    pub id: Uuid,
    /// `export` or `erase`.
    pub kind: &'static str,
    /// `queued`, `running`, `succeeded`, `failed` or `cancelled`.
    pub status: &'static str,
    /// When the subject must have an answer, extensions included.
    #[serde(with = "time::serde::rfc3339::option")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub deadline: Option<OffsetDateTime>,
    /// Whether the deadline was extended (Art. 12(3)).
    pub deadline_extended: bool,
    /// Tasks finished so far.
    pub tasks_done: u64,
    /// Tasks enqueued so far; it grows while the request is planned.
    pub tasks_total: u64,
    /// The volumes of a finished export that can still be downloaded.
    pub volumes: Vec<VolumeView>,
    /// Why a failed request failed, when the host shows it (`RequestPolicy::expose_failure_reason`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

// The failure text can name the subject (threat model), so Debug never prints it.
impl std::fmt::Debug for RequestView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RequestView")
            .field("id", &self.id)
            .field("kind", &self.kind)
            .field("status", &self.status)
            .field("deadline", &self.deadline)
            .field("deadline_extended", &self.deadline_extended)
            .field("tasks_done", &self.tasks_done)
            .field("tasks_total", &self.tasks_total)
            .field("volumes", &self.volumes)
            .field("error", &self.error.as_ref().map(|_| "<redacted>"))
            .finish()
    }
}

/// One of the caller's requests in a listing: the request, and when it started and ended.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[non_exhaustive]
pub struct RequestSummary {
    /// The request, as `GET /requests/{job}` answers it.
    #[serde(flatten)]
    pub request: RequestView,
    /// When it was requested.
    #[serde(with = "time::serde::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub created_at: OffsetDateTime,
    /// When it ended; `null` while it runs.
    #[serde(with = "time::serde::rfc3339::option")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub finished_at: Option<OffsetDateTime>,
}

/// The caller's requests, newest first.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[non_exhaustive]
pub struct RequestList {
    /// At most `limit` requests.
    pub requests: Vec<RequestSummary>,
}

/// A volume of an export that can still be downloaded.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[non_exhaustive]
pub struct VolumeView {
    /// The volume's number, from 1.
    pub volume: u32,
    /// `sealed`, opened by this service only, or `aes_zip`, a password-protected ZIP.
    pub format: &'static str,
    /// Size of the archive, in bytes.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bytes: Option<u64>,
    /// Lowercase hex sha256 of the archive, as the download's `Repr-Digest` carries it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// When it stops being downloadable.
    #[serde(
        with = "time::serde::rfc3339::option",
        skip_serializing_if = "Option::is_none"
    )]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<OffsetDateTime>,
    /// Downloads left before it is used up.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub downloads_left: Option<u32>,
}

/// The answer to an export request.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[non_exhaustive]
pub struct ExportCreated {
    /// The export: the new one, or the one already in progress.
    pub request: RequestView,
    /// Whether this call created it.
    pub created: bool,
}

/// A single-use download ticket.
///
/// `Debug` leaves out the ticket and the path that carries it.
#[derive(Clone, PartialEq, Eq, Serialize, ToSchema)]
#[non_exhaustive]
pub struct TicketView {
    /// The ticket: a bearer credential for one download. Shown once; not stored in clear.
    pub ticket: String,
    /// The download path relative to where the router is mounted: `downloads/{ticket}`.
    pub download: String,
    /// When the ticket stops being redeemable.
    #[serde(with = "time::serde::rfc3339")]
    #[schema(value_type = String, format = DateTime)]
    pub expires_at: OffsetDateTime,
}

impl std::fmt::Debug for TicketView {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TicketView")
            .field("ticket", &"<redacted>")
            .field("download", &"downloads/<redacted>")
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::{RequestView, TicketView};

    #[test]
    fn a_ticket_view_keeps_the_ticket_out_of_debug() {
        let view = TicketView {
            ticket: "secret-ticket".to_owned(),
            download: "downloads/secret-ticket".to_owned(),
            expires_at: time::OffsetDateTime::UNIX_EPOCH,
        };
        assert!(!format!("{view:?}").contains("secret-ticket"));
    }

    /// A shown failure reason can name the subject; the derived Debug once printed it.
    #[test]
    fn a_request_view_keeps_the_failure_reason_out_of_debug() {
        let view = RequestView {
            id: uuid::Uuid::nil(),
            kind: "export",
            status: "failed",
            deadline: None,
            deadline_extended: false,
            tasks_done: 0,
            tasks_total: 0,
            volumes: Vec::new(),
            error: Some("row of subject-42".to_owned()),
        };
        assert!(!format!("{view:?}").contains("subject-42"));
    }
}
