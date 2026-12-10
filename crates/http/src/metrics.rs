//! The metric names tabula-http records, and their descriptions for the host's recorder.

use std::time::Duration;

use http::StatusCode;

/// Requests sent, labelled by `section` and `status_class` (`2xx` to `5xx`, `1xx`, or `error`
/// when no response arrived).
pub const API_REQUESTS: &str = "tabula_api_requests_total";
/// Time per request, body included, labelled by `section`.
pub const API_REQUEST_DURATION: &str = "tabula_api_request_duration_seconds";
/// Time a request waited for the rate limiter, labelled by `section`.
pub const API_RATE_LIMIT_WAIT: &str = "tabula_api_rate_limit_wait_seconds";

/// Webhook deliveries, labelled by `endpoint` and `outcome` (`delivered`, `deferred` for a
/// failure that will be retried, `given_up`).
pub const WEBHOOK_DELIVERIES: &str = "tabula_webhook_deliveries_total";

// The facade when the `metrics` feature is on (the default); otherwise the same calls compile to
// nothing, with their arguments still evaluated so no label is left unused.
#[cfg(feature = "metrics")]
macro_rules! counter {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {
        ::metrics::counter!($name $(, $key => $value)*)
    };
}
#[cfg(not(feature = "metrics"))]
macro_rules! counter {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {{
        let _ = ($name, $(($key, $value)),*);
        $crate::metrics::Noop
    }};
}
#[cfg(feature = "metrics")]
macro_rules! histogram {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {
        ::metrics::histogram!($name $(, $key => $value)*)
    };
}
#[cfg(not(feature = "metrics"))]
macro_rules! histogram {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {{
        let _ = ($name, $(($key, $value)),*);
        $crate::metrics::Noop
    }};
}
/// What [`counter!`] and [`histogram!`] return without the `metrics` feature.
#[cfg(not(feature = "metrics"))]
pub(crate) struct Noop;

#[cfg(not(feature = "metrics"))]
impl Noop {
    #[expect(clippy::unused_self, reason = "stands in for the facade's handle")]
    pub(crate) const fn increment(&self, _: u64) {}
    #[expect(clippy::unused_self, reason = "stands in for the facade's handle")]
    pub(crate) const fn record(&self, _: f64) {}
}

/// Registers descriptions for every series above. Call once after installing a recorder. Does
/// nothing without the `metrics` feature.
pub fn describe() {
    #[cfg(feature = "metrics")]
    {
        ::metrics::describe_counter!(API_REQUESTS, "Requests sent to processor APIs.");
        ::metrics::describe_histogram!(
            API_REQUEST_DURATION,
            ::metrics::Unit::Seconds,
            "Time per processor API request, body included."
        );
        ::metrics::describe_counter!(WEBHOOK_DELIVERIES, "Webhook delivery attempts by outcome.");
        ::metrics::describe_histogram!(
            API_RATE_LIMIT_WAIT,
            ::metrics::Unit::Seconds,
            "Time a processor API request waited for the rate limiter."
        );
    }
}

pub(crate) fn request(section: &str, status: Option<StatusCode>) {
    let class = match status.map(|status| status.as_u16() / 100) {
        Some(1) => "1xx",
        Some(2) => "2xx",
        Some(3) => "3xx",
        Some(4) => "4xx",
        Some(5) => "5xx",
        _ => "error",
    };
    counter!(API_REQUESTS, "section" => section.to_owned(), "status_class" => class).increment(1);
}

pub(crate) fn request_duration(section: &str, elapsed: Duration) {
    histogram!(API_REQUEST_DURATION, "section" => section.to_owned()).record(elapsed.as_secs_f64());
}

pub(crate) fn rate_limited(section: &str, waited: Duration) {
    histogram!(API_RATE_LIMIT_WAIT, "section" => section.to_owned()).record(waited.as_secs_f64());
}

pub(crate) fn webhook(endpoint: &str, outcome: &'static str) {
    counter!(WEBHOOK_DELIVERIES, "endpoint" => endpoint.to_owned(), "outcome" => outcome)
        .increment(1);
}
