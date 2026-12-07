//! A [`Transport`] wrapped with origin pinning, limits, a rate limiter and bounded retries.

use std::borrow::Cow;
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};

use bytes::{Bytes, BytesMut};
use futures::StreamExt as _;
use governor::{DefaultDirectRateLimiter, Quota, RateLimiter};
use http::{HeaderMap, HeaderName, HeaderValue, Method, StatusCode, header};
use rand::RngExt as _;
use tabula_core::{SectionError, SectionErrorKind};
use url::Url;

use crate::classify::{Endpoint, classify, retry_after};
use crate::metrics;
use crate::settings::{ApiSettings, InvalidApiSettings};
use crate::transport::{BodyStream, Transport};

/// Most redirects one request follows, when following is on at all.
const MAX_REDIRECTS: u32 = 5;

/// One request, built against an [`ApiClient`]'s base URL.
///
/// The URL may hold subject data (an id in the path, an email address in the query); only the
/// `template` is ever logged or put in an error message.
#[derive(Clone)]
pub struct ApiRequest {
    method: Method,
    url: Url,
    template: Cow<'static, str>,
    headers: HeaderMap,
    body: Bytes,
}

impl fmt::Debug for ApiRequest {
    // Neither the URL, the header values nor the body: all may hold subject data or credentials.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiRequest")
            .field("method", &self.method)
            .field("template", &self.template)
            .field("headers", &self.headers.keys().collect::<Vec<_>>())
            .field("body_len", &self.body.len())
            .finish_non_exhaustive()
    }
}

impl ApiRequest {
    /// A request without headers or body. Prefer [`ApiClient::request`], which resolves a path
    /// against the base URL and checks its origin.
    pub fn new(method: Method, url: Url, template: impl Into<Cow<'static, str>>) -> Self {
        Self {
            method,
            url,
            template: template.into(),
            headers: HeaderMap::new(),
            body: Bytes::new(),
        }
    }

    /// Adds a header, keeping any of the same name.
    #[must_use]
    pub fn header(mut self, name: HeaderName, value: HeaderValue) -> Self {
        self.headers.append(name, value);
        self
    }

    /// Sets the body.
    #[must_use]
    pub fn body(mut self, body: impl Into<Bytes>) -> Self {
        self.body = body.into();
        self
    }

    /// Sets a JSON body and its `Content-Type`.
    #[must_use]
    pub fn json(mut self, body: &serde_json::Value) -> Self {
        self.headers.insert(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/json"),
        );
        self.body = Bytes::from(body.to_string());
        self
    }

    /// Appends query parameters to the URL.
    #[must_use]
    pub fn query(mut self, pairs: &[(&str, &str)]) -> Self {
        if !pairs.is_empty() {
            self.url.query_pairs_mut().extend_pairs(pairs);
        }
        self
    }

    /// The method.
    #[must_use]
    pub const fn method(&self) -> &Method {
        &self.method
    }

    /// The resolved URL. Holds subject data: do not log it.
    #[must_use]
    pub const fn url(&self) -> &Url {
        &self.url
    }

    /// The path template that names the request in logs and errors.
    #[must_use]
    pub fn template(&self) -> &str {
        &self.template
    }

    /// The headers.
    #[must_use]
    pub const fn headers(&self) -> &HeaderMap {
        &self.headers
    }
}

/// A response whose body has been read, within the size limit.
#[derive(Clone)]
pub struct ApiResponse {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
    url: Url,
    section: String,
    method: Method,
    template: Cow<'static, str>,
}

impl fmt::Debug for ApiResponse {
    // Neither the body nor the URL: both may hold subject data.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiResponse")
            .field("endpoint", &self.endpoint().to_string())
            .field("status", &self.status)
            .field("body_len", &self.body.len())
            .finish_non_exhaustive()
    }
}

impl ApiResponse {
    /// The status.
    #[must_use]
    pub const fn status(&self) -> StatusCode {
        self.status
    }

    /// The headers.
    #[must_use]
    pub const fn headers(&self) -> &HeaderMap {
        &self.headers
    }

    /// The body.
    #[must_use]
    pub const fn body(&self) -> &Bytes {
        &self.body
    }

    /// The URL that answered, after any redirect. Holds subject data: do not log it.
    #[must_use]
    pub const fn url(&self) -> &Url {
        &self.url
    }

    /// The endpoint, as error messages name it: section, method and path template.
    #[must_use]
    pub fn endpoint(&self) -> Endpoint<'_> {
        Endpoint {
            section: &self.section,
            method: &self.method,
            template: &self.template,
        }
    }

    /// [`classify`] applied to this response.
    ///
    /// # Errors
    /// As [`classify`].
    pub fn classify(&self) -> Result<(), SectionError> {
        classify(&self.endpoint(), self.status, &self.headers)
    }

    /// The body parsed as JSON.
    ///
    /// # Errors
    /// A permanent [`SectionError`] when the body is not JSON; the message does not quote it.
    pub fn json(&self) -> Result<serde_json::Value, SectionError> {
        serde_json::from_slice(&self.body).map_err(|_| {
            SectionError::permanent(format!("{}: response is not valid JSON", self.endpoint()))
        })
    }
}

/// A processor API client: a host [`Transport`] behind origin pinning, a per-request timeout, a
/// body limit, a per-process rate limiter and bounded in-attempt retries.
///
/// Cheap to clone; clones share the rate limiter. Build one per processor and section, at
/// startup.
#[derive(Clone)]
pub struct ApiClient {
    inner: Arc<Inner>,
}

struct Inner {
    section: String,
    settings: ApiSettings,
    base: Url,
    transport: Arc<dyn Transport>,
    limiter: Option<DefaultDirectRateLimiter>,
    idempotency_header: Option<HeaderName>,
}

impl fmt::Debug for ApiClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ApiClient")
            .field("section", &self.inner.section)
            .field("origin", &self.inner.base.origin().ascii_serialization())
            .finish_non_exhaustive()
    }
}

impl ApiClient {
    /// A client for `section` over `transport`.
    ///
    /// # Errors
    /// [`InvalidApiSettings`] when [`ApiSettings::validate`] refuses the settings.
    pub fn new(
        section: impl Into<String>,
        settings: ApiSettings,
        transport: Arc<dyn Transport>,
    ) -> Result<Self, InvalidApiSettings> {
        settings.validate()?;
        let base = settings.base_url()?;
        let limiter = settings.rate.map(|rate| {
            RateLimiter::direct(Quota::per_second(rate.per_second).allow_burst(rate.burst))
        });
        let idempotency_header = settings
            .idempotency_header
            .as_deref()
            .map(|name| {
                HeaderName::from_bytes(name.as_bytes())
                    .map_err(|_| InvalidApiSettings::IdempotencyHeader)
            })
            .transpose()?;
        Ok(Self {
            inner: Arc::new(Inner {
                section: section.into(),
                settings,
                base,
                transport,
                limiter,
                idempotency_header,
            }),
        })
    }

    /// The section this client serves, as errors and metrics name it.
    #[must_use]
    pub fn section(&self) -> &str {
        &self.inner.section
    }

    /// The settings it was built with.
    #[must_use]
    pub fn settings(&self) -> &ApiSettings {
        &self.inner.settings
    }

    /// The base URL, with a trailing slash.
    #[must_use]
    pub fn base_url(&self) -> &Url {
        &self.inner.base
    }

    /// The header the erasure helpers send their idempotency key in, if any.
    #[must_use]
    pub fn idempotency_header(&self) -> Option<&HeaderName> {
        self.inner.idempotency_header.as_ref()
    }

    /// Resolves `path` under the base URL: `customers/42` and `/customers/42` both become
    /// `<base>customers/42`. An absolute URL is accepted only on the base's origin.
    ///
    /// # Errors
    /// A permanent [`SectionError`] for a path that does not resolve, or resolves off the
    /// configured origin.
    pub fn url(&self, path: &str, template: &str) -> Result<Url, SectionError> {
        let endpoint = Endpoint {
            section: &self.inner.section,
            method: &Method::GET,
            template,
        };
        let url = self
            .inner
            .base
            .join(path.trim_start_matches('/'))
            .map_err(|_| SectionError::permanent(format!("{endpoint}: path does not resolve")))?;
        self.check_origin(&url, template)?;
        Ok(url)
    }

    /// A request for `path` (see [`ApiClient::url`]), named by `template` in logs and errors.
    ///
    /// # Errors
    /// As [`ApiClient::url`].
    pub fn request(
        &self,
        method: Method,
        path: &str,
        template: impl Into<Cow<'static, str>>,
    ) -> Result<ApiRequest, SectionError> {
        let template = template.into();
        let url = self.url(path, &template)?;
        Ok(ApiRequest::new(method, url, template))
    }

    /// Refuses a URL off the configured origin (scheme, host and port).
    ///
    /// # Errors
    /// A permanent [`SectionError`] naming the template, never the URL.
    pub fn check_origin(&self, url: &Url, template: &str) -> Result<(), SectionError> {
        if url.origin() == self.inner.base.origin() {
            Ok(())
        } else {
            Err(SectionError::permanent(format!(
                "{}: {template} refused a URL outside the configured origin",
                self.inner.section
            )))
        }
    }

    /// Sends `request` and requires a 2xx answer.
    ///
    /// # Errors
    /// As [`ApiClient::execute`], and the [`classify`] error of a final status that is not 2xx.
    pub async fn send(&self, request: ApiRequest) -> Result<ApiResponse, SectionError> {
        let response = self.execute(request).await?;
        response.classify()?;
        Ok(response)
    }

    /// Sends `request` and returns the final response, whatever its status.
    ///
    /// A request is retried within the attempt, up to
    /// [`RetrySettings::max`](crate::RetrySettings::max) times with full-jitter backoff, when it
    /// is idempotent (`GET`, `HEAD`, `PUT`, `DELETE`, `OPTIONS`, or any request carrying the
    /// configured idempotency header) and it failed below HTTP, timed out, or was answered 408,
    /// 425, 429 or 5xx. A `Retry-After` longer than
    /// [`RetrySettings::max_delay`](crate::RetrySettings::max_delay) ends the retries at once,
    /// so the engine reschedules the task and frees the worker.
    ///
    /// # Errors
    /// A transient [`SectionError`] when the last try failed below HTTP or timed out; a
    /// permanent one when the body exceeds
    /// [`ApiSettings::max_body_bytes`](crate::ApiSettings::max_body_bytes) or a redirect leaves
    /// the origin.
    pub async fn execute(&self, request: ApiRequest) -> Result<ApiResponse, SectionError> {
        self.check_origin(&request.url, &request.template)?;
        let idempotent = matches!(
            request.method,
            Method::GET | Method::HEAD | Method::PUT | Method::DELETE | Method::OPTIONS
        ) || self
            .inner
            .idempotency_header
            .as_ref()
            .is_some_and(|name| request.headers.contains_key(name));
        let retries = self.inner.settings.retries;
        let mut retry = 0;
        loop {
            let outcome = self.once(&request).await;
            let hint = match &outcome {
                Ok(response) if retryable(response.status) => {
                    retry_after(&response.headers, SystemTime::now())
                }
                Err(error) if error.kind == SectionErrorKind::Transient => None,
                _ => return outcome,
            };
            if !idempotent || retry >= retries.max {
                return outcome;
            }
            if hint.is_some_and(|after| after > retries.max_delay) {
                return outcome;
            }
            let ceiling = retries
                .base
                .saturating_mul(2_u32.saturating_pow(retry))
                .min(retries.max_delay);
            let wait = jitter(ceiling).max(hint.unwrap_or_default());
            tracing::debug!(
                section = %self.inner.section,
                template = %request.template,
                retry = retry + 1,
                wait_ms = u64::try_from(wait.as_millis()).unwrap_or(u64::MAX),
                "retrying request",
            );
            tokio::time::sleep(wait).await;
            retry += 1;
        }
    }

    /// One try, following redirects when allowed.
    ///
    /// Every hop takes a rate-limit token, and all hops share one
    /// [`ApiSettings::timeout`](crate::ApiSettings::timeout) budget.
    async fn once(&self, request: &ApiRequest) -> Result<ApiResponse, SectionError> {
        let label = Endpoint {
            section: &self.inner.section,
            method: &request.method,
            template: &request.template,
        }
        .to_string();
        let mut url = request.url.clone();
        let mut method = request.method.clone();
        let mut hops = 0;
        let mut deadline = None;
        loop {
            self.wait_for_rate().await;
            let started = Instant::now();
            let deadline = *deadline.get_or_insert(started + self.inner.settings.timeout);
            let outcome = tokio::time::timeout_at(
                deadline.into(),
                self.exchange(&method, &url, request, &label),
            )
            .await;
            metrics::request_duration(&self.inner.section, started.elapsed());
            let (status, headers, body) = match outcome {
                Err(_elapsed) => {
                    metrics::request(&self.inner.section, None);
                    return Err(SectionError::transient(format!("{label} timed out")));
                }
                Ok(Err(error)) => {
                    metrics::request(&self.inner.section, None);
                    return Err(error);
                }
                Ok(Ok(parts)) => parts,
            };
            metrics::request(&self.inner.section, Some(status));
            let follow = self.inner.settings.follow_redirects
                && status.is_redirection()
                && matches!(method, Method::GET | Method::HEAD)
                && status != StatusCode::NOT_MODIFIED;
            if !follow {
                return Ok(ApiResponse {
                    status,
                    headers,
                    body,
                    url,
                    section: self.inner.section.clone(),
                    method: request.method.clone(),
                    template: request.template.clone(),
                });
            }
            if hops == MAX_REDIRECTS {
                return Err(SectionError::permanent(format!(
                    "{label}: more than {MAX_REDIRECTS} redirects"
                )));
            }
            let target = headers
                .get(header::LOCATION)
                .and_then(|value| value.to_str().ok())
                .and_then(|location| url.join(location).ok())
                .ok_or_else(|| {
                    SectionError::permanent(format!("{label} answered {status} without a location"))
                })?;
            self.check_origin(&target, &request.template)?;
            if status == StatusCode::SEE_OTHER {
                method = Method::GET;
            }
            url = target;
            hops += 1;
        }
    }

    /// Sends one request and reads its body within the limit.
    async fn exchange(
        &self,
        method: &Method,
        url: &Url,
        request: &ApiRequest,
        label: &str,
    ) -> Result<(StatusCode, HeaderMap, Bytes), SectionError> {
        let mut builder = http::Request::builder()
            .method(method.clone())
            .uri(url.as_str());
        if let Some(headers) = builder.headers_mut() {
            headers.clone_from(&request.headers);
        }
        let body = if method == request.method {
            request.body.clone()
        } else {
            Bytes::new()
        };
        let outgoing = builder
            .body(body)
            .map_err(|_| SectionError::permanent(format!("{label}: request is malformed")))?;
        let response = self
            .inner
            .transport
            .send(outgoing)
            .await
            .map_err(|error| SectionError::transient(format!("{label}: {error}")))?;
        let (parts, body) = response.into_parts();
        let body = read_limited(
            body,
            self.inner.settings.max_body_bytes,
            &parts.headers,
            label,
        )
        .await?;
        Ok((parts.status, parts.headers, body))
    }

    async fn wait_for_rate(&self) {
        let Some(limiter) = &self.inner.limiter else {
            return;
        };
        let started = Instant::now();
        limiter.until_ready().await;
        let waited = started.elapsed();
        if !waited.is_zero() {
            metrics::rate_limited(&self.inner.section, waited);
        }
    }
}

const fn retryable(status: StatusCode) -> bool {
    matches!(status.as_u16(), 408 | 425 | 429 | 500..=599)
}

fn jitter(ceiling: Duration) -> Duration {
    let nanos = u64::try_from(ceiling.as_nanos()).unwrap_or(u64::MAX);
    Duration::from_nanos(rand::rng().random_range(0..=nanos))
}

async fn read_limited(
    mut body: BodyStream,
    limit: u64,
    headers: &HeaderMap,
    label: &str,
) -> Result<Bytes, SectionError> {
    let too_large =
        || SectionError::permanent(format!("{label}: response body exceeds {limit} bytes"));
    let declared = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok());
    if declared.is_some_and(|length| length > limit) {
        return Err(too_large());
    }
    let mut buffer = BytesMut::new();
    while let Some(chunk) = body.next().await {
        let chunk = chunk.map_err(|error| SectionError::transient(format!("{label}: {error}")))?;
        if u64::try_from(buffer.len() + chunk.len()).unwrap_or(u64::MAX) > limit {
            return Err(too_large());
        }
        buffer.extend_from_slice(&chunk);
    }
    Ok(buffer.freeze())
}
