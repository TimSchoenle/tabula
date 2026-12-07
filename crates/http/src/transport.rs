//! The seam to the host's HTTP client.

use std::error::Error;
use std::fmt;
use std::pin::Pin;

use async_trait::async_trait;
use bytes::Bytes;
use futures::Stream;

/// A response body, read chunk by chunk so the client can stop at its size limit.
pub type BodyStream = Pin<Box<dyn Stream<Item = Result<Bytes, TransportError>> + Send>>;

/// The host's HTTP client. Authentication, TLS, proxies and connection pooling stay on the
/// host's side; tabula-http never sees a credential.
///
/// The transport must not follow redirects itself: the client follows them only when
/// [`ApiSettings::follow_redirects`](crate::ApiSettings::follow_redirects) allows, and only to
/// the same origin.
#[async_trait]
pub trait Transport: Send + Sync {
    /// Sends one request and returns the response head with its body as a stream.
    ///
    /// # Errors
    /// [`TransportError`] when no response arrived: the connection failed, timed out or broke.
    async fn send(
        &self,
        request: http::Request<Bytes>,
    ) -> Result<http::Response<BodyStream>, TransportError>;
}

/// What went wrong below HTTP.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum TransportErrorKind {
    /// The connection could not be made or broke before a response arrived.
    Connect,
    /// The transport's own timeout fired.
    Timeout,
    /// The response body broke off.
    Body,
    /// Anything else; treated like a broken connection.
    Other,
}

/// A request that got no complete response. Always retried as transient.
///
/// The client never puts the source error into a [`SectionError`](tabula_core::SectionError)
/// message, since a host error may quote the URL and with it subject data; it is kept for the
/// host's own logs, through [`Error::source`]; `Debug` shows only the kind and whether a
/// source is present.
pub struct TransportError {
    kind: TransportErrorKind,
    source: Option<Box<dyn Error + Send + Sync>>,
}

impl TransportError {
    /// An error of `kind` with no source.
    #[must_use]
    pub const fn new(kind: TransportErrorKind) -> Self {
        Self { kind, source: None }
    }

    /// An error of `kind` caused by `source`.
    pub fn with_source(
        kind: TransportErrorKind,
        source: impl Error + Send + Sync + 'static,
    ) -> Self {
        Self {
            kind,
            source: Some(Box::new(source)),
        }
    }

    /// What went wrong.
    #[must_use]
    pub const fn kind(&self) -> TransportErrorKind {
        self.kind
    }
}

impl fmt::Debug for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TransportError")
            .field("kind", &self.kind)
            .field("has_source", &self.source.is_some())
            .finish()
    }
}

impl fmt::Display for TransportError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.kind {
            TransportErrorKind::Connect => "connection failed",
            TransportErrorKind::Timeout => "transport timed out",
            TransportErrorKind::Body => "response body broke off",
            TransportErrorKind::Other => "transport failed",
        })
    }
}

impl Error for TransportError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        self.source
            .as_deref()
            .map(|source| source as &(dyn Error + 'static))
    }
}

/// A body that is already in memory, as one chunk.
pub fn full_body(bytes: impl Into<Bytes>) -> BodyStream {
    let bytes = bytes.into();
    Box::pin(futures::stream::iter(
        (!bytes.is_empty()).then_some(Ok(bytes)),
    ))
}
