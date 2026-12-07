//! [`ReqwestTransport`]: a [`Transport`] over a [`reqwest::Client`].

use std::fmt;

use async_trait::async_trait;
use bytes::Bytes;
use futures::TryStreamExt as _;

use crate::transport::{BodyStream, Transport, TransportError, TransportErrorKind};

/// A [`Transport`] over a [`reqwest::Client`] the host built and owns.
///
/// The client must not follow redirects: build it from [`ReqwestTransport::builder`], or set
/// [`reqwest::redirect::Policy::none`] yourself. [`ApiClient`](crate::ApiClient) follows them
/// only when its settings allow, and only to the same origin; a client that follows on its own
/// would bypass that check, and nothing here can detect it.
///
/// No TLS backend is enabled by this feature. Enable one on the host's own `reqwest` dependency;
/// without one, `https` URLs fail to connect.
///
/// Errors keep their `reqwest` source for the host's logs, with the URL stripped, since it may
/// hold subject data.
///
/// `Debug` leaves the client out: its default headers may carry the host's credentials.
#[derive(Clone)]
pub struct ReqwestTransport {
    client: reqwest::Client,
}

impl fmt::Debug for ReqwestTransport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReqwestTransport").finish_non_exhaustive()
    }
}

impl ReqwestTransport {
    /// A transport over `client`, which must not follow redirects (see the type docs).
    #[must_use]
    pub const fn new(client: reqwest::Client) -> Self {
        Self { client }
    }

    /// A [`reqwest::ClientBuilder`] with redirects off, for the host to finish (timeouts,
    /// proxies, default headers carrying credentials) and pass to [`ReqwestTransport::new`].
    pub fn builder() -> reqwest::ClientBuilder {
        reqwest::Client::builder().redirect(reqwest::redirect::Policy::none())
    }
}

#[async_trait]
impl Transport for ReqwestTransport {
    async fn send(
        &self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<BodyStream>, TransportError> {
        let request = reqwest::Request::try_from(request).map_err(convert)?;
        let response = self.client.execute(request).await.map_err(convert)?;
        let mut head = http::Response::builder()
            .status(response.status())
            .version(response.version());
        if let Some(headers) = head.headers_mut() {
            headers.clone_from(response.headers());
        }
        let body: BodyStream = Box::pin(response.bytes_stream().map_err(convert));
        head.body(body)
            .map_err(|error| TransportError::with_source(TransportErrorKind::Other, error))
    }
}

fn convert(error: reqwest::Error) -> TransportError {
    let kind = if error.is_timeout() {
        TransportErrorKind::Timeout
    } else if error.is_connect() {
        TransportErrorKind::Connect
    } else if error.is_body() || error.is_decode() {
        TransportErrorKind::Body
    } else {
        TransportErrorKind::Other
    };
    TransportError::with_source(kind, error.without_url())
}
