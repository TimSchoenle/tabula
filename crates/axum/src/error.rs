//! Errors as RFC 9457 problem details.

use axum::Json;
use axum::response::{IntoResponse, Response};
use http::{HeaderValue, StatusCode, header};
use serde::Serialize;
use tabula_core::StoreError;
use utoipa::ToSchema;

/// An error response (`application/problem+json`, RFC 9457). It names no subject, job of
/// another subject or store detail.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[non_exhaustive]
pub struct Problem {
    /// A stable URI naming the kind of problem, such as `urn:tabula:problem:not-found`.
    #[serde(rename = "type")]
    pub kind: String,
    /// A short summary of the kind.
    pub title: String,
    /// The HTTP status.
    pub status: u16,
    /// What went wrong with this request.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// The router's errors, each one status and problem kind.
#[derive(Debug)]
pub(crate) enum ApiError {
    Unauthenticated,
    NotFound,
    /// A volume that existed but can no longer be downloaded.
    Gone,
    NotCancellable,
    /// The store failed; logged where it happened.
    Unavailable,
    /// The host's [`crate::Authorize`] refused, with its own answer.
    Denied(crate::Denied),
    /// A query parameter is out of range.
    BadRequest(&'static str),
    /// A `Range` that starts past the end of a volume of `size` bytes.
    RangeNotSatisfiable {
        /// The volume's size.
        size: u64,
    },
}

impl ApiError {
    /// Logs a store failure and turns it into a response that reveals nothing of it.
    pub(crate) fn store(err: &StoreError) -> Self {
        tracing::error!(error = %err, "a store call failed while serving a request");
        Self::Unavailable
    }

    /// Status, kind, title and detail; `None` for a refusal, which carries its own response.
    const fn parts(
        &self,
    ) -> Option<(StatusCode, &'static str, &'static str, Option<&'static str>)> {
        Some(match self {
            Self::Unauthenticated => (
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
                "Not authenticated",
                None,
            ),
            Self::NotFound => (StatusCode::NOT_FOUND, "not-found", "Not found", None),
            Self::Gone => (
                StatusCode::GONE,
                "gone",
                "No longer available",
                Some("the volume expired, was purged or has no downloads left"),
            ),
            Self::NotCancellable => (
                StatusCode::CONFLICT,
                "not-cancellable",
                "Not cancellable",
                Some("an erasure cannot be cancelled"),
            ),
            Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
                "Temporarily unavailable",
                Some("try again later"),
            ),
            Self::BadRequest(detail) => (
                StatusCode::BAD_REQUEST,
                "bad-request",
                "Bad request",
                Some(*detail),
            ),
            Self::RangeNotSatisfiable { .. } => (
                StatusCode::RANGE_NOT_SATISFIABLE,
                "range-not-satisfiable",
                "Range not satisfiable",
                Some("the range starts past the end of the volume"),
            ),
            Self::Denied(_) => return None,
        })
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let Some((status, kind, title, detail)) = self.parts() else {
            let mut response = match self {
                Self::Denied(denied) => denied.0,
                _ => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
            };
            response
                .headers_mut()
                .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
            return response;
        };
        let range_size = match self {
            Self::RangeNotSatisfiable { size } => Some(size),
            _ => None,
        };
        let problem = Problem {
            kind: format!("urn:tabula:problem:{kind}"),
            title: title.to_owned(),
            status: status.as_u16(),
            detail: detail.map(str::to_owned),
        };
        let mut response = (status, Json(problem)).into_response();
        let headers = response.headers_mut();
        headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/problem+json"),
        );
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        if let Some(size) = range_size {
            headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
            if let Ok(range) = HeaderValue::from_str(&format!("bytes */{size}")) {
                headers.insert(header::CONTENT_RANGE, range);
            }
        }
        response
    }
}
