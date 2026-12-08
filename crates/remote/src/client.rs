//! The task API client: the generated stub, a bearer token on every call.

use std::path::PathBuf;
use std::sync::Mutex;
use std::time::{Duration, Instant};

use secrecy::{ExposeSecret as _, SecretString};
use tabula_proto::task::v1 as pb;
use tabula_proto::task::v1::task_service_client::TaskServiceClient;
use tonic::metadata::MetadataValue;
use tonic::transport::Channel;
use tonic::{Request, Status};

/// Where the bearer token of each call comes from.
pub trait TokenSource: Send + Sync {
    /// The token to send now.
    ///
    /// # Errors
    /// A message when no token can be read; the call fails as `UNAUTHENTICATED` without
    /// reaching the server.
    fn token(&self) -> Result<SecretString, String>;
}

/// A token that never changes, for tests and callers that refresh it themselves.
pub struct StaticToken(pub SecretString);

impl TokenSource for StaticToken {
    fn token(&self) -> Result<SecretString, String> {
        Ok(self.0.clone())
    }
}

/// A token read from a file, such as a projected Kubernetes ServiceAccount token, which the
/// kubelet rotates in place. Read again at most once a minute.
pub struct TokenFile {
    path: PathBuf,
    cached: Mutex<Option<(Instant, SecretString)>>,
}

impl TokenFile {
    /// How long a read token is used before the file is read again. The kubelet replaces the
    /// token well before it expires (at 80% of its lifetime), so a minute is never stale.
    pub const REFRESH: Duration = Duration::from_mins(1);

    /// A source reading `path`.
    pub fn new(path: impl Into<PathBuf>) -> Self {
        Self {
            path: path.into(),
            cached: Mutex::new(None),
        }
    }
}

impl TokenSource for TokenFile {
    fn token(&self) -> Result<SecretString, String> {
        let mut cached = self
            .cached
            .lock()
            .map_err(|_| "the token cache is poisoned".to_owned())?;
        if let Some((at, token)) = cached.as_ref()
            && at.elapsed() < Self::REFRESH
        {
            return Ok(token.clone());
        }
        let text = std::fs::read_to_string(&self.path)
            .map_err(|e| format!("cannot read {}: {e}", self.path.display()))?;
        let token = text.trim();
        if token.is_empty() {
            return Err(format!("{} is empty", self.path.display()));
        }
        let token = SecretString::from(token.to_owned());
        *cached = Some((Instant::now(), token.clone()));
        Ok(token)
    }
}

/// The task API on a channel, sending `tokens`' token with every call. Cheap to clone.
#[derive(Clone)]
pub struct TaskClient {
    inner: TaskServiceClient<Channel>,
    tokens: std::sync::Arc<dyn TokenSource>,
}

impl std::fmt::Debug for TaskClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TaskClient").finish_non_exhaustive()
    }
}

/// Largest message the client sends or reads: the server's limit.
pub const MAX_MESSAGE_BYTES: usize = 16 << 20;

impl TaskClient {
    /// A client on `channel`, which the caller builds with the TLS and keepalive it needs.
    pub fn new(channel: Channel, tokens: std::sync::Arc<dyn TokenSource>) -> Self {
        Self {
            inner: TaskServiceClient::new(channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES)
                .max_encoding_message_size(MAX_MESSAGE_BYTES),
            tokens,
        }
    }

    fn request<T>(&self, body: T) -> Result<Request<T>, Status> {
        let token = self.tokens.token().map_err(Status::unauthenticated)?;
        let value: MetadataValue<_> = format!("Bearer {}", token.expose_secret())
            .parse()
            .map_err(|_| Status::unauthenticated("the token is not a valid header value"))?;
        let mut request = Request::new(body);
        request.metadata_mut().insert("authorization", value);
        Ok(request)
    }

    pub(crate) async fn register(
        &self,
        body: pb::RegisterSectionRequest,
    ) -> Result<pb::RegisterSectionResponse, Status> {
        let request = self.request(body)?;
        Ok(self
            .inner
            .clone()
            .register_section(request)
            .await?
            .into_inner())
    }

    pub(crate) async fn claim(&self, body: pb::ClaimRequest) -> Result<pb::ClaimResponse, Status> {
        let request = self.request(body)?;
        Ok(self.inner.clone().claim(request).await?.into_inner())
    }

    pub(crate) async fn heartbeat(
        &self,
        body: pb::HeartbeatRequest,
    ) -> Result<pb::HeartbeatResponse, Status> {
        let request = self.request(body)?;
        Ok(self.inner.clone().heartbeat(request).await?.into_inner())
    }

    pub(crate) async fn append_rows(
        &self,
        body: pb::AppendRowsRequest,
    ) -> Result<pb::AppendRowsResponse, Status> {
        let request = self.request(body)?;
        Ok(self.inner.clone().append_rows(request).await?.into_inner())
    }

    pub(crate) async fn report_erase(&self, body: pb::ReportEraseRequest) -> Result<(), Status> {
        let request = self.request(body)?;
        self.inner.clone().report_erase(request).await?;
        Ok(())
    }

    pub(crate) async fn complete(
        &self,
        body: pb::CompleteRequest,
    ) -> Result<pb::CompleteResponse, Status> {
        let request = self.request(body)?;
        Ok(self.inner.clone().complete(request).await?.into_inner())
    }

    pub(crate) async fn fail(&self, body: pb::FailRequest) -> Result<pb::FailResponse, Status> {
        let request = self.request(body)?;
        Ok(self.inner.clone().fail(request).await?.into_inner())
    }

    pub(crate) async fn release(
        &self,
        body: pb::ReleaseRequest,
    ) -> Result<pb::ReleaseResponse, Status> {
        let request = self.request(body)?;
        Ok(self.inner.clone().release(request).await?.into_inner())
    }

    pub(crate) async fn watch(
        &self,
        body: pb::WatchRestrictionsRequest,
    ) -> Result<tonic::Streaming<pb::WatchRestrictionsResponse>, Status> {
        let request = self.request(body)?;
        Ok(self
            .inner
            .clone()
            .watch_restrictions(request)
            .await?
            .into_inner())
    }
}

/// Whether a failed call may succeed when made again unchanged.
pub(crate) fn retryable(status: &Status) -> bool {
    matches!(
        status.code(),
        tonic::Code::Unavailable
            | tonic::Code::DeadlineExceeded
            | tonic::Code::ResourceExhausted
            | tonic::Code::Aborted
            | tonic::Code::Internal
            | tonic::Code::Unknown
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_token_file_is_trimmed_and_cached() {
        let dir = tempfile::tempdir().expect("dir");
        let path = dir.path().join("token");
        std::fs::write(&path, "abc\n").expect("write");
        let source = TokenFile::new(&path);
        assert_eq!(source.token().expect("token").expose_secret(), "abc");
        // Rotated on disk, still served from the cache within the refresh period.
        std::fs::write(&path, "def").expect("write");
        assert_eq!(source.token().expect("token").expose_secret(), "abc");
        std::fs::write(&path, "  ").expect("write");
        assert!(TokenFile::new(&path).token().is_err());
        assert!(TokenFile::new(dir.path().join("missing")).token().is_err());
    }
}
