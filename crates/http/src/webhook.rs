//! Delivers job and restriction events to webhooks: signed, retried with backoff, one cursor per endpoint.
//!
//! [`WebhookDispatcher`] reads the store's [`EventOutbox`], so an event goes out only once the
//! change it reports has committed. Requests follow the Standard Webhooks scheme: a JSON body,
//! and `webhook-id`, `webhook-timestamp` and `webhook-signature` headers, the signature being
//! `v1,` and the base64 HMAC-SHA256 of `"{id}.{timestamp}.{body}"` under the endpoint's
//! secret. A receiver checks it and rejects stale timestamps and repeated ids; delivery is at
//! least once.
//!
//! A failed delivery is retried with exponential backoff without holding back the events after
//! it, so a receiver may see events out of order and should order them by the body's `seq`.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use base64::Engine as _;
use bytes::Bytes;
use futures::StreamExt as _;
use hmac::{Hmac, KeyInit as _, Mac as _};
use secrecy::{ExposeSecret as _, SecretSlice};
use sha2::Sha256;
use tabula_core::{
    AuditEvent, Clock, EndpointCursor, EndpointId, EventKind, EventOutbox, StoreError, TenantId,
};
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::transport::Transport;

/// Shortest secret accepted, in bytes, as Standard Webhooks recommends.
pub const MIN_SECRET_BYTES: usize = 24;

/// The key an endpoint's requests are signed with. Wiped on drop and never printed.
#[derive(Clone)]
pub struct WebhookSecret(Arc<SecretSlice<u8>>);

impl std::fmt::Debug for WebhookSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("WebhookSecret(..)")
    }
}

/// Error returned for a webhook secret that cannot sign.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidWebhookSecret {
    /// The text is not standard base64, with or without the `whsec_` prefix.
    #[error("a webhook secret must be standard base64, optionally prefixed with `whsec_`")]
    Encoding,
    /// The secret is shorter than [`MIN_SECRET_BYTES`].
    #[error("a webhook secret must be at least {MIN_SECRET_BYTES} bytes, not {0}")]
    Short(usize),
}

impl WebhookSecret {
    /// Reads a secret written as `whsec_` and standard base64, the Standard Webhooks form, or
    /// as bare base64.
    ///
    /// # Errors
    /// [`InvalidWebhookSecret`] for text that is not base64 or a secret under
    /// [`MIN_SECRET_BYTES`].
    pub fn parse(text: &str) -> Result<Self, InvalidWebhookSecret> {
        let text = text.trim();
        let encoded = text.strip_prefix("whsec_").unwrap_or(text);
        let bytes = base64::engine::general_purpose::STANDARD
            .decode(encoded)
            .map_err(|_| InvalidWebhookSecret::Encoding)?;
        Self::from_bytes(bytes)
    }

    /// The secret `bytes`.
    ///
    /// # Errors
    /// [`InvalidWebhookSecret::Short`] under [`MIN_SECRET_BYTES`].
    pub fn from_bytes(bytes: Vec<u8>) -> Result<Self, InvalidWebhookSecret> {
        if bytes.len() < MIN_SECRET_BYTES {
            return Err(InvalidWebhookSecret::Short(bytes.len()));
        }
        Ok(Self(Arc::new(SecretSlice::from(bytes))))
    }

    /// The `webhook-signature` value for a message: `v1,` and the base64 HMAC-SHA256 of
    /// `"{id}.{timestamp}.{body}"`.
    #[must_use]
    pub fn sign(&self, id: &str, timestamp: i64, body: &[u8]) -> String {
        let mut mac = <Hmac<Sha256>>::new_from_slice(self.0.expose_secret())
            .unwrap_or_else(|_| unreachable!("HMAC takes a key of any length"));
        mac.update(id.as_bytes());
        mac.update(b".");
        mac.update(timestamp.to_string().as_bytes());
        mac.update(b".");
        mac.update(body);
        let tag = mac.finalize().into_bytes();
        format!(
            "v1,{}",
            base64::engine::general_purpose::STANDARD.encode(tag)
        )
    }
}

/// One receiver of job events. `Debug` shows only the URL's scheme, host and port: its path or
/// query may carry a token.
#[derive(Clone)]
#[non_exhaustive]
pub struct WebhookEndpoint {
    /// Names the endpoint's cursor in the outbox. Keep it when the URL changes, or the endpoint
    /// starts over from the events recorded after the change.
    pub id: EndpointId,
    /// Where events are posted. Must be `https`, or `http` spelled out for a receiver inside
    /// the cluster.
    pub url: Url,
    /// The key requests are signed with.
    pub secret: WebhookSecret,
    /// The kinds sent; empty sends every kind.
    pub events: BTreeSet<EventKind>,
    /// Sends only this tenant's events; `None` sends every tenant's.
    pub tenant: Option<TenantId>,
}

impl std::fmt::Debug for WebhookEndpoint {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookEndpoint")
            .field("id", &self.id)
            .field("url", &redacted(&self.url))
            .field("secret", &self.secret)
            .field("events", &self.events)
            .field("tenant", &self.tenant)
            .finish()
    }
}

/// `scheme://host[:port]/…`: what a log may show of a receiver's URL.
fn redacted(url: &Url) -> String {
    let host = url.host_str().unwrap_or_default();
    match url.port() {
        Some(port) => format!("{}://{host}:{port}/…", url.scheme()),
        None => format!("{}://{host}/…", url.scheme()),
    }
}

impl WebhookEndpoint {
    /// A receiver named `id` at `url`, signed with `secret`, sent every kind of every tenant.
    #[must_use]
    pub const fn new(id: EndpointId, url: Url, secret: WebhookSecret) -> Self {
        Self {
            id,
            url,
            secret,
            events: BTreeSet::new(),
            tenant: None,
        }
    }

    fn wants(&self, kind: EventKind, tenant: &TenantId) -> bool {
        (self.events.is_empty() || self.events.contains(&kind))
            && self.tenant.as_ref().is_none_or(|t| t == tenant)
    }
}

/// How the dispatcher retries and paces itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct WebhookPolicy {
    /// Attempts per event before it is given up on; at least 1.
    pub max_attempts: u32,
    /// Wait before the first retry; each further retry waits twice as long.
    pub retry_base: Duration,
    /// Longest wait between retries.
    pub retry_max: Duration,
    /// Longest one request may take.
    pub timeout: Duration,
    /// Events read per endpoint per pass.
    pub batch: u32,
    /// Longest wait between passes when no event wakes the dispatcher.
    pub poll: Duration,
    /// Endpoints served at once in a pass, so a slow receiver delays only its own events. Each
    /// holds a store connection for its pass; at least 1.
    pub concurrency: u32,
}

impl Default for WebhookPolicy {
    /// 8 attempts, retries from 30 seconds doubling up to 6 hours (about 2 hours of retries in
    /// all), 10-second requests, batches of 100, a pass at least every 30 seconds and 4
    /// endpoints at once.
    fn default() -> Self {
        Self {
            max_attempts: 8,
            retry_base: Duration::from_secs(30),
            retry_max: Duration::from_hours(6),
            timeout: Duration::from_secs(10),
            batch: 100,
            poll: Duration::from_secs(30),
            concurrency: 4,
        }
    }
}

impl WebhookPolicy {
    /// The wait before attempt `attempts + 1`.
    fn backoff(&self, attempts: u32) -> Duration {
        let doublings = attempts.saturating_sub(1).min(30);
        self.retry_base
            .saturating_mul(1u32 << doublings)
            .min(self.retry_max)
    }
}

/// What one [`WebhookDispatcher::dispatch`] pass did, summed over endpoints.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct DispatchReport {
    /// Events delivered, retries included.
    pub delivered: u64,
    /// Deliveries that failed and will be retried.
    pub deferred: u64,
    /// Deliveries given up on after the last attempt.
    pub given_up: u64,
    /// Endpoints skipped because another dispatcher held them.
    pub busy: u64,
}

impl DispatchReport {
    fn add(&mut self, other: Self) {
        self.delivered += other.delivered;
        self.deferred += other.deferred;
        self.given_up += other.given_up;
        self.busy += other.busy;
    }
}

/// Posts job events from the outbox to every configured endpoint.
pub struct WebhookDispatcher {
    outbox: Arc<dyn EventOutbox>,
    transport: Arc<dyn Transport>,
    clock: Arc<dyn Clock>,
    endpoints: Vec<WebhookEndpoint>,
    policy: WebhookPolicy,
}

impl std::fmt::Debug for WebhookDispatcher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WebhookDispatcher")
            .field("endpoints", &self.endpoints.len())
            .field("policy", &self.policy)
            .finish_non_exhaustive()
    }
}

/// Error returned for endpoints the dispatcher cannot serve.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidWebhooks {
    /// Two endpoints share an id, and with it a cursor.
    #[error("webhook endpoint id {0} is used twice")]
    Duplicate(EndpointId),
    /// An endpoint's URL is not plain `http(s)`, or carries credentials or a fragment.
    #[error("webhook endpoint {0} needs a plain http(s) URL without credentials or fragment")]
    Url(EndpointId),
    /// `max_attempts`, `batch` or `concurrency` is 0.
    #[error("webhook max_attempts, batch and concurrency must be at least 1")]
    Policy,
}

impl WebhookDispatcher {
    /// A dispatcher for `endpoints`, reading `outbox` and sending through `transport`.
    ///
    /// # Errors
    /// [`InvalidWebhooks`] for a repeated endpoint id, a URL that is not plain `http(s)`, or a
    /// policy with no attempts, an empty batch or no concurrency.
    pub fn new(
        outbox: Arc<dyn EventOutbox>,
        transport: Arc<dyn Transport>,
        clock: Arc<dyn Clock>,
        endpoints: Vec<WebhookEndpoint>,
        policy: WebhookPolicy,
    ) -> Result<Self, InvalidWebhooks> {
        if policy.max_attempts == 0 || policy.batch == 0 || policy.concurrency == 0 {
            return Err(InvalidWebhooks::Policy);
        }
        let mut seen = BTreeSet::new();
        for endpoint in &endpoints {
            if !seen.insert(endpoint.id.clone()) {
                return Err(InvalidWebhooks::Duplicate(endpoint.id.clone()));
            }
            let url = &endpoint.url;
            let plain = matches!(url.scheme(), "http" | "https")
                && url.has_host()
                && url.username().is_empty()
                && url.password().is_none()
                && url.fragment().is_none();
            if !plain {
                return Err(InvalidWebhooks::Url(endpoint.id.clone()));
            }
        }
        Ok(Self {
            outbox,
            transport,
            clock,
            endpoints,
            policy,
        })
    }

    /// Runs passes until `shutdown` is cancelled, waiting between them for a new event or
    /// [`WebhookPolicy::poll`]. A pass that fails on the store is logged and retried at the
    /// next one.
    ///
    /// Shutdown does not wait for a pass: one cut short commits nothing, so the events it sent
    /// are sent again by the next pass, under the same `webhook-id`.
    pub async fn run(&self, shutdown: &CancellationToken) {
        while !shutdown.is_cancelled() {
            tokio::select! {
                () = shutdown.cancelled() => return,
                result = self.dispatch() => {
                    if let Err(err) = result {
                        tracing::warn!(error = %err, "tabula webhook pass failed");
                    }
                }
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = self.outbox.wait_for_events(self.policy.poll) => {}
            }
        }
    }

    /// One pass: for every endpoint another dispatcher does not hold, retries what is due, then
    /// sends up to [`WebhookPolicy::batch`] new events. Up to [`WebhookPolicy::concurrency`]
    /// endpoints are served at once.
    ///
    /// # Errors
    /// The first [`StoreError`] an endpoint met; every other endpoint still finishes its pass
    /// and keeps what it recorded.
    pub async fn dispatch(&self) -> Result<DispatchReport, StoreError> {
        let limit = usize::try_from(self.policy.concurrency).unwrap_or(usize::MAX);
        let passes: Vec<_> = futures::stream::iter(&self.endpoints)
            .map(|endpoint| self.endpoint_pass(endpoint))
            .buffer_unordered(limit)
            .collect()
            .await;
        let mut report = DispatchReport::default();
        let mut first_error = None;
        for pass in passes {
            match pass {
                Ok(done) => report.add(done),
                Err(err) => {
                    first_error.get_or_insert(err);
                }
            }
        }
        first_error.map_or(Ok(report), Err)
    }

    /// One endpoint's share of a pass, under its cursor lock.
    async fn endpoint_pass(
        &self,
        endpoint: &WebhookEndpoint,
    ) -> Result<DispatchReport, StoreError> {
        let mut report = DispatchReport::default();
        let Some(mut cursor) = self.outbox.lock_endpoint(&endpoint.id).await? else {
            report.busy += 1;
            return Ok(report);
        };
        self.retry_due(endpoint, cursor.as_mut(), &mut report)
            .await?;
        self.send_new(endpoint, cursor.as_mut(), &mut report)
            .await?;
        cursor.commit().await?;
        Ok(report)
    }

    async fn retry_due(
        &self,
        endpoint: &WebhookEndpoint,
        cursor: &mut dyn EndpointCursor,
        report: &mut DispatchReport,
    ) -> Result<(), StoreError> {
        for retry in cursor.due(self.clock.now(), self.policy.batch).await? {
            // The endpoint may have been reconfigured since the event failed: what it no longer
            // wants is dropped, never sent.
            if !wanted(endpoint, &retry.event) {
                cursor.delivered(retry.event.seq).await?;
                continue;
            }
            let attempts = retry.attempts.saturating_add(1);
            match self.deliver(endpoint, &retry.event).await {
                Ok(()) => {
                    cursor.delivered(retry.event.seq).await?;
                    report.delivered += 1;
                }
                Err(error) => {
                    self.failed(endpoint, cursor, retry.event.seq, attempts, &error, report)
                        .await?;
                }
            }
        }
        Ok(())
    }

    async fn send_new(
        &self,
        endpoint: &WebhookEndpoint,
        cursor: &mut dyn EndpointCursor,
        report: &mut DispatchReport,
    ) -> Result<(), StoreError> {
        let events = cursor.next(self.policy.batch).await?;
        let Some(last) = events.last().map(|e| e.position) else {
            return Ok(());
        };
        for item in &events {
            if !wanted(endpoint, &item.event) {
                continue;
            }
            match self.deliver(endpoint, &item.event).await {
                Ok(()) => report.delivered += 1,
                Err(error) => {
                    self.failed(endpoint, cursor, item.event.seq, 1, &error, report)
                        .await?;
                }
            }
        }
        cursor.advance(last).await
    }

    async fn failed(
        &self,
        endpoint: &WebhookEndpoint,
        cursor: &mut dyn EndpointCursor,
        seq: u64,
        attempts: u32,
        error: &str,
        report: &mut DispatchReport,
    ) -> Result<(), StoreError> {
        let retry_at = (attempts < self.policy.max_attempts).then(|| {
            let wait = time::Duration::try_from(self.policy.backoff(attempts))
                .unwrap_or(time::Duration::MAX);
            self.clock.now().saturating_add(wait)
        });
        if retry_at.is_some() {
            report.deferred += 1;
            crate::metrics::webhook(endpoint.id.as_str(), "deferred");
        } else {
            report.given_up += 1;
            crate::metrics::webhook(endpoint.id.as_str(), "given_up");
            tracing::warn!(endpoint = %endpoint.id, seq, error, "tabula webhook given up");
        }
        cursor.defer(seq, attempts, retry_at, error).await
    }

    /// Posts one event. The error names the failure (a status or a transport kind), never the
    /// URL, which may carry a token.
    async fn deliver(&self, endpoint: &WebhookEndpoint, event: &AuditEvent) -> Result<(), String> {
        let kind = EventKind::of(&event.action).ok_or("not a published event")?;
        let body = Bytes::from(body(kind, event)?);
        let id = format!("evt_{}", event.seq);
        let timestamp = self.clock.now().unix_timestamp();
        let request = http::Request::post(endpoint.url.as_str())
            .header(http::header::CONTENT_TYPE, "application/json")
            .header(http::header::USER_AGENT, "tabula-webhook")
            .header("webhook-id", &id)
            .header("webhook-timestamp", timestamp.to_string())
            .header(
                "webhook-signature",
                endpoint.secret.sign(&id, timestamp, &body),
            )
            .body(body)
            .map_err(|_| "the request could not be built".to_owned())?;
        let sent = tokio::time::timeout(self.policy.timeout, self.transport.send(request)).await;
        let response = match sent {
            Err(_) => return Err("timed out".to_owned()),
            Ok(Err(err)) => return Err(format!("no response ({:?})", err.kind())),
            Ok(Ok(response)) => response,
        };
        // The body is not read: only the status counts.
        let status = response.status();
        if status.is_success() {
            crate::metrics::webhook(endpoint.id.as_str(), "delivered");
            Ok(())
        } else {
            Err(format!("status {}", status.as_u16()))
        }
    }
}

/// Whether `endpoint` takes `event`: a published kind it asks for, of a tenant it serves.
fn wanted(endpoint: &WebhookEndpoint, event: &AuditEvent) -> bool {
    EventKind::of(&event.action).is_some_and(|kind| endpoint.wants(kind, &event.tenant))
}

/// The request body: `{"type", "timestamp", "data": {"job_id", "tenant", "seq", "detail"}}`;
/// `job_id` is null for a restriction's event.
fn body(kind: EventKind, event: &AuditEvent) -> Result<Vec<u8>, String> {
    let action = serde_json::to_value(&event.action).map_err(|_| "unserializable event")?;
    let timestamp = event
        .at
        .format(&time::format_description::well_known::Rfc3339)
        .map_err(|_| "unformattable time")?;
    let body = serde_json::json!({
        "type": kind.as_str(),
        "timestamp": timestamp,
        "data": {
            "job_id": event.job,
            "tenant": event.tenant,
            "seq": event.seq,
            "detail": action.get("detail").cloned().unwrap_or(serde_json::Value::Null),
        },
    });
    serde_json::to_vec(&body).map_err(|_| "unserializable body".to_owned())
}

#[cfg(feature = "serde")]
pub use settings::{WebhookEndpointSettings, WebhookSettings, WebhookSettingsError};

#[cfg(feature = "serde")]
mod settings {
    use std::collections::{BTreeMap, BTreeSet};
    use std::sync::Arc;
    use std::time::Duration;

    use secrecy::{ExposeSecret as _, SecretString};
    use tabula_core::{
        Clock, EndpointId, EventKind, EventOutbox, InvalidEndpointId, InvalidTenantId, TenantId,
    };
    use url::Url;

    use super::{
        InvalidWebhookSecret, InvalidWebhooks, WebhookDispatcher, WebhookEndpoint, WebhookPolicy,
        WebhookSecret,
    };
    use crate::transport::Transport;

    /// Webhook endpoints and the dispatcher's policy, as configuration names them. Every field
    /// but `endpoints` has [`WebhookPolicy::default`]'s value by default.
    #[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
    #[non_exhaustive]
    pub struct WebhookSettings {
        /// The receivers, by id: 1 to 64 of `[a-z0-9_-]`, the name of the endpoint's cursor.
        #[serde(default)]
        #[cfg_attr(feature = "describe", config(element))]
        pub endpoints: BTreeMap<String, WebhookEndpointSettings>,
        /// Attempts per event before it is given up on.
        #[serde(default = "defaults::max_attempts")]
        #[cfg_attr(feature = "describe", config(range(min = 1)))]
        pub max_attempts: u32,
        /// Wait before the first retry; each further retry waits twice as long.
        #[serde(with = "terrace_scalars::duration", default = "defaults::retry_base")]
        #[cfg_attr(
            feature = "describe",
            config(scalar_from = "terrace_scalars::DurationText")
        )]
        pub retry_base: Duration,
        /// Longest wait between retries.
        #[serde(with = "terrace_scalars::duration", default = "defaults::retry_max")]
        #[cfg_attr(
            feature = "describe",
            config(scalar_from = "terrace_scalars::DurationText")
        )]
        pub retry_max: Duration,
        /// Longest one request may take.
        #[serde(with = "terrace_scalars::duration", default = "defaults::timeout")]
        #[cfg_attr(
            feature = "describe",
            config(scalar_from = "terrace_scalars::DurationText")
        )]
        pub timeout: Duration,
        /// Events read per endpoint per pass.
        #[serde(default = "defaults::batch")]
        #[cfg_attr(feature = "describe", config(range(min = 1)))]
        pub batch: u32,
        /// Longest wait between passes when no event wakes the dispatcher.
        #[serde(with = "terrace_scalars::duration", default = "defaults::poll")]
        #[cfg_attr(
            feature = "describe",
            config(scalar_from = "terrace_scalars::DurationText")
        )]
        pub poll: Duration,
        /// Endpoints served at once in a pass; each holds a store connection for its pass.
        #[serde(default = "defaults::concurrency")]
        #[cfg_attr(feature = "describe", config(range(min = 1)))]
        pub concurrency: u32,
    }

    /// One receiver, as configuration names it. `Debug` redacts the URL as
    /// [`WebhookEndpoint`] does; serializing writes it whole, so written configuration reads
    /// back the same.
    #[derive(Clone, serde::Serialize, serde::Deserialize)]
    #[serde(deny_unknown_fields)]
    #[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
    #[non_exhaustive]
    pub struct WebhookEndpointSettings {
        /// Where events are posted: `https`, or `http` spelled out for a receiver in the
        /// cluster.
        #[cfg_attr(feature = "describe", config(scalar_from = "terrace_scalars::UrlText"))]
        pub url: String,
        /// The signing secret: `whsec_` and standard base64, at least 24 bytes.
        #[serde(skip_serializing)]
        #[cfg_attr(feature = "describe", config(secret))]
        pub secret: SecretString,
        /// The kinds sent; empty sends every kind.
        #[serde(default)]
        #[cfg_attr(feature = "describe", config(element_values))]
        pub events: Vec<EventKind>,
        /// Sends only this tenant's events; unset sends every tenant's.
        #[serde(default)]
        pub tenant: Option<String>,
    }

    impl WebhookEndpointSettings {
        /// A receiver at `url` signed with `secret`, sent every kind of every tenant.
        #[must_use]
        pub fn new(url: impl Into<String>, secret: SecretString) -> Self {
            Self {
                url: url.into(),
                secret,
                events: Vec::new(),
                tenant: None,
            }
        }
    }

    impl std::fmt::Debug for WebhookEndpointSettings {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            let url = Url::parse(&self.url).map_or_else(
                |_| "(does not parse)".to_owned(),
                |url| super::redacted(&url),
            );
            f.debug_struct("WebhookEndpointSettings")
                .field("url", &url)
                .field("secret", &self.secret)
                .field("events", &self.events)
                .field("tenant", &self.tenant)
                .finish()
        }
    }

    mod defaults {
        use std::time::Duration;

        use super::WebhookPolicy;

        pub(super) fn max_attempts() -> u32 {
            WebhookPolicy::default().max_attempts
        }
        pub(super) fn retry_base() -> Duration {
            WebhookPolicy::default().retry_base
        }
        pub(super) fn retry_max() -> Duration {
            WebhookPolicy::default().retry_max
        }
        pub(super) fn timeout() -> Duration {
            WebhookPolicy::default().timeout
        }
        pub(super) fn batch() -> u32 {
            WebhookPolicy::default().batch
        }
        pub(super) fn poll() -> Duration {
            WebhookPolicy::default().poll
        }
        pub(super) fn concurrency() -> u32 {
            WebhookPolicy::default().concurrency
        }
    }

    impl Default for WebhookSettings {
        fn default() -> Self {
            let policy = WebhookPolicy::default();
            Self {
                endpoints: BTreeMap::new(),
                max_attempts: policy.max_attempts,
                retry_base: policy.retry_base,
                retry_max: policy.retry_max,
                timeout: policy.timeout,
                batch: policy.batch,
                poll: policy.poll,
                concurrency: policy.concurrency,
            }
        }
    }

    /// Error returned for webhook settings that do not make a dispatcher. Names the endpoint,
    /// never its URL or secret.
    #[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
    #[non_exhaustive]
    pub enum WebhookSettingsError {
        /// An endpoint id is not 1 to 64 of `[a-z0-9_-]`.
        #[error(transparent)]
        Id(#[from] InvalidEndpointId),
        /// An endpoint's URL does not parse.
        #[error("webhook endpoint {0} has a URL that does not parse")]
        Url(String),
        /// An endpoint's secret cannot sign.
        #[error("webhook endpoint {endpoint}: {source}")]
        Secret {
            /// The endpoint.
            endpoint: String,
            /// Why.
            source: InvalidWebhookSecret,
        },
        /// An endpoint's tenant is not a valid tenant id.
        #[error("webhook endpoint {endpoint}: {source}")]
        Tenant {
            /// The endpoint.
            endpoint: String,
            /// Why.
            source: InvalidTenantId,
        },
        /// The dispatcher refused the endpoints or the policy.
        #[error(transparent)]
        Invalid(#[from] InvalidWebhooks),
    }

    impl WebhookSettings {
        /// The policy these settings name.
        #[must_use]
        pub const fn policy(&self) -> WebhookPolicy {
            WebhookPolicy {
                max_attempts: self.max_attempts,
                retry_base: self.retry_base,
                retry_max: self.retry_max,
                timeout: self.timeout,
                batch: self.batch,
                poll: self.poll,
                concurrency: self.concurrency,
            }
        }

        /// The endpoints these settings name.
        ///
        /// # Errors
        /// [`WebhookSettingsError`] for an id, URL, secret or tenant that does not parse.
        pub fn endpoints(&self) -> Result<Vec<WebhookEndpoint>, WebhookSettingsError> {
            self.endpoints
                .iter()
                .map(|(id, endpoint)| {
                    let parsed = EndpointId::new(id.as_str())?;
                    let url = Url::parse(&endpoint.url)
                        .map_err(|_| WebhookSettingsError::Url(id.clone()))?;
                    let secret = WebhookSecret::parse(endpoint.secret.expose_secret()).map_err(
                        |source| WebhookSettingsError::Secret {
                            endpoint: id.clone(),
                            source,
                        },
                    )?;
                    let tenant = endpoint
                        .tenant
                        .as_deref()
                        .map(TenantId::new)
                        .transpose()
                        .map_err(|source| WebhookSettingsError::Tenant {
                            endpoint: id.clone(),
                            source,
                        })?;
                    Ok(WebhookEndpoint {
                        id: parsed,
                        url,
                        secret,
                        events: endpoint.events.iter().copied().collect::<BTreeSet<_>>(),
                        tenant,
                    })
                })
                .collect()
        }

        /// A dispatcher for these endpoints.
        ///
        /// # Errors
        /// As [`endpoints`](Self::endpoints) and [`WebhookDispatcher::new`].
        pub fn build(
            &self,
            outbox: Arc<dyn EventOutbox>,
            transport: Arc<dyn Transport>,
            clock: Arc<dyn Clock>,
        ) -> Result<WebhookDispatcher, WebhookSettingsError> {
            Ok(WebhookDispatcher::new(
                outbox,
                transport,
                clock,
                self.endpoints()?,
                self.policy(),
            )?)
        }
    }
}
