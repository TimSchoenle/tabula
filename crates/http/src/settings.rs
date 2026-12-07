//! How a processor API is reached: base URL, limits, rate and retries.

use std::num::NonZeroU32;
use std::time::Duration;

use url::Url;

/// Settings for one processor API, as [`ApiClient::new`](crate::ApiClient::new) takes them.
///
/// Credentials are not here: they belong to the host's [`Transport`](crate::Transport).
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct ApiSettings {
    /// Base URL every request must stay on: scheme, host and port are pinned, and a URL the API
    /// returns (a `Link` header, a cursor URL, a redirect) that leaves them is refused. Plain
    /// `http://` is accepted only when spelled out here.
    #[cfg_attr(feature = "describe", config(scalar_from = "terrace_scalars::UrlText"))]
    pub base_url: String,
    /// Longest one request may take, body included.
    #[cfg_attr(
        feature = "serde",
        serde(with = "terrace_scalars::duration", default = "defaults::timeout")
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub timeout: Duration,
    /// Largest response body read, in bytes; a larger one fails the task for good.
    #[cfg_attr(feature = "serde", serde(default = "defaults::max_body_bytes"))]
    #[cfg_attr(feature = "describe", config(range(min = 1)))]
    pub max_body_bytes: u64,
    /// Most pages one partition may walk; a longer walk fails the task for good.
    #[cfg_attr(feature = "serde", serde(default = "defaults::max_pages"))]
    pub max_pages: NonZeroU32,
    /// Most items one page may hold.
    #[cfg_attr(feature = "serde", serde(default = "defaults::max_items_per_page"))]
    pub max_items_per_page: NonZeroU32,
    /// Requests per second this process sends to the API; unset sends without a limit.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(feature = "describe", config(nested))]
    pub rate: Option<RateSettings>,
    /// Retries within one attempt, for idempotent requests only.
    #[cfg_attr(feature = "serde", serde(default))]
    #[cfg_attr(feature = "describe", config(nested))]
    pub retries: RetrySettings,
    /// Follows same-origin redirects of `GET` and `HEAD`; off, a redirect fails the task.
    #[cfg_attr(feature = "serde", serde(default))]
    pub follow_redirects: bool,
    /// Header the erasure helpers send their idempotency key in, such as `Idempotency-Key`;
    /// unset sends none.
    #[cfg_attr(feature = "serde", serde(default = "defaults::idempotency_header"))]
    pub idempotency_header: Option<String>,
}

/// A token bucket: `per_second` requests a second on average, up to `burst` at once.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct RateSettings {
    /// Requests per second, on average.
    pub per_second: NonZeroU32,
    /// Requests that may be sent at once after a quiet spell.
    pub burst: NonZeroU32,
}

impl RateSettings {
    /// `per_second` requests a second, in bursts of up to `burst`.
    #[must_use]
    pub const fn new(per_second: NonZeroU32, burst: NonZeroU32) -> Self {
        Self { per_second, burst }
    }
}

/// Bounded retries within one attempt, with full-jitter exponential backoff.
///
/// Anything longer goes back to the engine as a transient error carrying the API's
/// `Retry-After`, which frees the worker slot.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct RetrySettings {
    /// Retries after the first try; 0 retries nothing.
    #[cfg_attr(feature = "serde", serde(default = "defaults::retries_max"))]
    pub max: u32,
    /// Ceiling of the first wait; doubles per retry.
    #[cfg_attr(
        feature = "serde",
        serde(with = "terrace_scalars::duration", default = "defaults::retries_base")
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub base: Duration,
    /// Longest single wait. A `Retry-After` longer than this is not waited out in the attempt.
    #[cfg_attr(
        feature = "serde",
        serde(
            with = "terrace_scalars::duration",
            default = "defaults::retries_max_delay"
        )
    )]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub max_delay: Duration,
}

impl Default for RetrySettings {
    fn default() -> Self {
        Self {
            max: defaults::retries_max(),
            base: defaults::retries_base(),
            max_delay: defaults::retries_max_delay(),
        }
    }
}

impl RetrySettings {
    /// Up to `max` retries, waiting at most `base * 2^n`, never more than `max_delay`.
    #[must_use]
    pub const fn new(max: u32, base: Duration, max_delay: Duration) -> Self {
        Self {
            max,
            base,
            max_delay,
        }
    }
}

mod defaults {
    use std::num::NonZeroU32;
    use std::time::Duration;

    pub(super) const fn timeout() -> Duration {
        Duration::from_secs(30)
    }

    pub(super) const fn max_body_bytes() -> u64 {
        16 * 1024 * 1024
    }

    pub(super) const fn max_pages() -> NonZeroU32 {
        NonZeroU32::new(1_000).expect("non-zero literal")
    }

    pub(super) const fn max_items_per_page() -> NonZeroU32 {
        NonZeroU32::new(10_000).expect("non-zero literal")
    }

    pub(super) const fn retries_max() -> u32 {
        3
    }

    pub(super) const fn retries_base() -> Duration {
        Duration::from_millis(250)
    }

    pub(super) const fn retries_max_delay() -> Duration {
        Duration::from_secs(10)
    }

    #[cfg_attr(not(feature = "serde"), expect(dead_code, reason = "a serde default"))]
    #[expect(clippy::unnecessary_wraps, reason = "the default of an optional field")]
    pub(super) fn idempotency_header() -> Option<String> {
        Some(super::DEFAULT_IDEMPOTENCY_HEADER.to_owned())
    }
}

/// The header [`ApiSettings::idempotency_header`] defaults to.
pub const DEFAULT_IDEMPOTENCY_HEADER: &str = "Idempotency-Key";

/// Why [`ApiSettings`] cannot be used.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidApiSettings {
    /// `base_url` is not an absolute URL.
    #[error("base_url is not a valid URL: {0}")]
    BaseUrl(#[from] url::ParseError),
    /// `base_url` is not `http` or `https`, or carries credentials, a query or a fragment.
    #[error("base_url must be a plain http(s) URL without credentials, query or fragment")]
    BaseUrlShape,
    /// A timing that must be positive is zero.
    #[error("{0} must be positive")]
    Zero(&'static str),
    /// `retries.base` exceeds `retries.max_delay`.
    #[error("retries.base ({base:?}) exceeds retries.max_delay ({max:?})")]
    RetryRange {
        /// The configured base.
        base: Duration,
        /// The configured ceiling.
        max: Duration,
    },
    /// `idempotency_header` is not a valid header name.
    #[error("idempotency_header is not a valid HTTP header name")]
    IdempotencyHeader,
}

impl ApiSettings {
    /// Settings for the API at `base_url`, with every other field at its default.
    pub fn new(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
            timeout: defaults::timeout(),
            max_body_bytes: defaults::max_body_bytes(),
            max_pages: defaults::max_pages(),
            max_items_per_page: defaults::max_items_per_page(),
            rate: None,
            retries: RetrySettings::default(),
            follow_redirects: false,
            idempotency_header: Some(DEFAULT_IDEMPOTENCY_HEADER.to_owned()),
        }
    }

    /// Sets [`ApiSettings::timeout`].
    #[must_use]
    pub const fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    /// Sets [`ApiSettings::max_body_bytes`].
    #[must_use]
    pub const fn with_max_body_bytes(mut self, bytes: u64) -> Self {
        self.max_body_bytes = bytes;
        self
    }

    /// Sets [`ApiSettings::max_pages`].
    #[must_use]
    pub const fn with_max_pages(mut self, pages: NonZeroU32) -> Self {
        self.max_pages = pages;
        self
    }

    /// Sets [`ApiSettings::max_items_per_page`].
    #[must_use]
    pub const fn with_max_items_per_page(mut self, items: NonZeroU32) -> Self {
        self.max_items_per_page = items;
        self
    }

    /// Sets [`ApiSettings::rate`].
    #[must_use]
    pub const fn with_rate(mut self, rate: Option<RateSettings>) -> Self {
        self.rate = rate;
        self
    }

    /// Sets [`ApiSettings::retries`].
    #[must_use]
    pub const fn with_retries(mut self, retries: RetrySettings) -> Self {
        self.retries = retries;
        self
    }

    /// Sets [`ApiSettings::follow_redirects`].
    #[must_use]
    pub const fn with_follow_redirects(mut self, follow: bool) -> Self {
        self.follow_redirects = follow;
        self
    }

    /// Sets [`ApiSettings::idempotency_header`].
    #[must_use]
    pub fn with_idempotency_header(mut self, header: Option<String>) -> Self {
        self.idempotency_header = header;
        self
    }

    /// Checks what deserialization cannot. [`ApiClient::new`](crate::ApiClient::new) calls it.
    ///
    /// # Errors
    /// [`InvalidApiSettings`] for a base URL that is not a plain absolute `http(s)` URL, a zero
    /// `timeout`, `max_body_bytes` or `retries.base`, `retries.base` above `retries.max_delay`,
    /// or an `idempotency_header` that is not a header name.
    pub fn validate(&self) -> Result<(), InvalidApiSettings> {
        self.base_url()?;
        if self.timeout.is_zero() {
            return Err(InvalidApiSettings::Zero("timeout"));
        }
        if self.max_body_bytes == 0 {
            return Err(InvalidApiSettings::Zero("max_body_bytes"));
        }
        if self.retries.base.is_zero() {
            return Err(InvalidApiSettings::Zero("retries.base"));
        }
        if self.retries.base > self.retries.max_delay {
            return Err(InvalidApiSettings::RetryRange {
                base: self.retries.base,
                max: self.retries.max_delay,
            });
        }
        if let Some(header) = &self.idempotency_header {
            http::HeaderName::from_bytes(header.as_bytes())
                .map_err(|_| InvalidApiSettings::IdempotencyHeader)?;
        }
        Ok(())
    }

    /// The parsed base URL, with a trailing slash so relative paths resolve under it.
    pub(crate) fn base_url(&self) -> Result<Url, InvalidApiSettings> {
        let mut url = Url::parse(&self.base_url)?;
        let plain = matches!(url.scheme(), "http" | "https")
            && url.has_host()
            && url.username().is_empty()
            && url.password().is_none()
            && url.query().is_none()
            && url.fragment().is_none();
        if !plain {
            return Err(InvalidApiSettings::BaseUrlShape);
        }
        if !url.path().ends_with('/') {
            let path = format!("{}/", url.path());
            url.set_path(&path);
        }
        Ok(url)
    }
}
