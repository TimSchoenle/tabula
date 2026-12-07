//! Status codes and `Retry-After` mapped onto the engine's error kinds.

use std::fmt;
use std::time::{Duration, SystemTime};

use http::{HeaderMap, Method, StatusCode, header};
use tabula_core::SectionError;

/// The longest `Retry-After` honoured. The job store caps it again, at
/// `PgStoreConfig::retry_after_max`; this bound only keeps a hostile value from overflowing.
pub const MAX_RETRY_AFTER: Duration = Duration::from_hours(24);

/// Names a request in error messages and metrics: the section, the method and the path
/// *template* (`/customers/{id}`), never the resolved path, its query or its body, which may hold
/// subject data.
#[derive(Clone, Copy, Debug)]
pub struct Endpoint<'a> {
    /// The section the request is for.
    pub section: &'a str,
    /// The request method.
    pub method: &'a Method,
    /// The path template, such as `/v1/customers/{id}/charges`.
    pub template: &'a str,
}

impl fmt::Display for Endpoint<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}: {} {}", self.section, self.method, self.template)
    }
}

/// Maps a response status to `Ok` or a [`SectionError`].
///
/// | Status | Result |
/// |---|---|
/// | 2xx | `Ok` |
/// | 408, 425, 429, 5xx | transient, with the response's `Retry-After` |
/// | 401, 403 | permanent: the credentials were rejected |
/// | other 4xx, 1xx, 3xx | permanent |
///
/// # Errors
/// The [`SectionError`] for every status that is not 2xx. Its message names the endpoint and the
/// status only.
pub fn classify(
    endpoint: &Endpoint<'_>,
    status: StatusCode,
    headers: &HeaderMap,
) -> Result<(), SectionError> {
    if status.is_success() {
        return Ok(());
    }
    let code = status.as_u16();
    let error = match code {
        408 | 425 | 429 | 500..=599 => {
            let error = SectionError::transient(format!("{endpoint} answered {code}"));
            match retry_after(headers, SystemTime::now()) {
                Some(after) => error.retry_after(after),
                None => error,
            }
        }
        401 | 403 => {
            SectionError::permanent(format!("{endpoint} answered {code}: credentials rejected"))
        }
        300..=399 => {
            SectionError::permanent(format!("{endpoint} answered {code}: redirect not followed"))
        }
        _ => SectionError::permanent(format!("{endpoint} answered {code}")),
    };
    Err(error)
}

/// Reads `Retry-After`, as delay seconds or an HTTP date, relative to `now`.
///
/// A date in the past reads as zero. A value beyond [`MAX_RETRY_AFTER`] reads as that cap. A
/// malformed or repeated header reads as `None`, so the store's own backoff applies.
#[must_use]
pub fn retry_after(headers: &HeaderMap, now: SystemTime) -> Option<Duration> {
    let mut values = headers.get_all(header::RETRY_AFTER).iter();
    let value = values.next()?;
    if values.next().is_some() {
        return None;
    }
    let text = value.to_str().ok()?.trim();
    let after = if !text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()) {
        // Digits only, so a parse failure is an overflow: read it as the cap.
        text.parse::<u64>()
            .map_or(MAX_RETRY_AFTER, Duration::from_secs)
    } else {
        let at = httpdate::parse_http_date(text).ok()?;
        at.duration_since(now).unwrap_or(Duration::ZERO)
    };
    Some(after.min(MAX_RETRY_AFTER))
}

#[cfg(test)]
mod tests {
    use http::HeaderValue;

    use super::*;

    fn endpoint() -> Endpoint<'static> {
        Endpoint {
            section: "billing",
            method: &Method::GET,
            template: "/customers/{id}",
        }
    }

    fn headers(retry_after: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::RETRY_AFTER,
            HeaderValue::from_str(retry_after).expect("valid header"),
        );
        headers
    }

    #[test]
    fn maps_every_status_class() {
        use tabula_core::SectionErrorKind::{Permanent, Transient};
        let none = HeaderMap::new();
        for (code, kind) in [
            (200, None),
            (204, None),
            (101, Some(Permanent)),
            (301, Some(Permanent)),
            (400, Some(Permanent)),
            (401, Some(Permanent)),
            (403, Some(Permanent)),
            (404, Some(Permanent)),
            (408, Some(Transient)),
            (409, Some(Permanent)),
            (425, Some(Transient)),
            (429, Some(Transient)),
            (500, Some(Transient)),
            (503, Some(Transient)),
            (599, Some(Transient)),
        ] {
            let status = StatusCode::from_u16(code).expect("valid status");
            let result = classify(&endpoint(), status, &none);
            assert_eq!(result.err().map(|error| error.kind), kind, "{code}");
        }
    }

    #[test]
    fn messages_name_the_endpoint_and_status_only() {
        let error =
            classify(&endpoint(), StatusCode::FORBIDDEN, &HeaderMap::new()).expect_err("forbidden");
        assert_eq!(
            error.message,
            "billing: GET /customers/{id} answered 403: credentials rejected"
        );
    }

    #[test]
    fn carries_retry_after_on_transient_errors() {
        let error = classify(&endpoint(), StatusCode::TOO_MANY_REQUESTS, &headers("120"))
            .expect_err("throttled");
        assert_eq!(error.retry_after, Some(Duration::from_secs(120)));
        let error =
            classify(&endpoint(), StatusCode::NOT_FOUND, &headers("120")).expect_err("missing");
        assert_eq!(error.retry_after, None);
    }

    #[test]
    fn reads_seconds_and_dates() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        assert_eq!(retry_after(&headers("0"), now), Some(Duration::ZERO));
        assert_eq!(
            retry_after(&headers(" 30 "), now),
            Some(Duration::from_secs(30))
        );
        let later = httpdate::fmt_http_date(now + Duration::from_secs(90));
        assert_eq!(
            retry_after(&headers(&later), now),
            Some(Duration::from_secs(90))
        );
        let earlier = httpdate::fmt_http_date(now - Duration::from_secs(90));
        assert_eq!(retry_after(&headers(&earlier), now), Some(Duration::ZERO));
    }

    #[test]
    fn caps_and_rejects_hostile_values() {
        let now = SystemTime::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
        assert_eq!(
            retry_after(&headers("99999999"), now),
            Some(MAX_RETRY_AFTER)
        );
        assert_eq!(
            retry_after(&headers("999999999999999999999999"), now),
            Some(MAX_RETRY_AFTER)
        );
        for malformed in ["", "-1", "1.5", "soon", "30s"] {
            assert_eq!(retry_after(&headers(malformed), now), None, "{malformed:?}");
        }
        let mut twice = headers("1");
        twice.append(header::RETRY_AFTER, HeaderValue::from_static("2"));
        assert_eq!(retry_after(&twice, now), None);
        assert_eq!(retry_after(&HeaderMap::new(), now), None);
    }
}
