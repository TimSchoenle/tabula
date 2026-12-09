//! Sends a W3C trace context (`traceparent`) with each task API call.

use std::future::Future;
use std::sync::Arc;
use std::task::{Context, Poll};

use tabula_proto::trace::{TRACEPARENT, TraceParent};
use tower_service::Service;

tokio::task_local! {
    static CURRENT: TraceParent;
}

/// Where the trace context of a call comes from.
///
/// The default, [`TaskTrace`], uses the context [`RemoteWorker`](crate::RemoteWorker) starts for
/// each task it runs. A service with its own tracer (OpenTelemetry, say) implements this to hand
/// out its current context instead, so the server's spans join its traces.
pub trait TraceSource: Send + Sync {
    /// The context to send now; `None` sends none.
    fn current(&self) -> Option<TraceParent>;
}

/// The context of the task the call is made for: a fresh trace per task, so the worker's and
/// the server's log lines for one task share a trace id. Calls made outside a task (register,
/// claim) carry none.
#[derive(Clone, Copy, Debug, Default)]
pub struct TaskTrace;

impl TraceSource for TaskTrace {
    fn current(&self) -> Option<TraceParent> {
        current()
    }
}

/// The trace context the current task runs in, if any.
#[must_use]
pub fn current() -> Option<TraceParent> {
    CURRENT.try_with(|parent| *parent).ok()
}

/// Runs `work` with `parent` as its trace context.
pub(crate) async fn scope<F: Future>(parent: TraceParent, work: F) -> F::Output {
    CURRENT.scope(parent, work).await
}

/// A new trace with a random trace id and span id, sampled.
pub(crate) fn fresh() -> Option<TraceParent> {
    let trace = uuid::Uuid::new_v4().into_bytes();
    let span = uuid::Uuid::new_v4().into_bytes();
    let mut parent_id = [0; 8];
    parent_id.copy_from_slice(&span[..8]);
    TraceParent::new(trace, parent_id, true)
}

/// Adds the source's `traceparent` to every request on the inner channel.
#[derive(Clone)]
pub(crate) struct TraceContext<S> {
    inner: S,
    source: Arc<dyn TraceSource>,
}

impl<S> TraceContext<S> {
    pub(crate) fn new(inner: S, source: Arc<dyn TraceSource>) -> Self {
        Self { inner, source }
    }
}

impl<S, B> Service<http::Request<B>> for TraceContext<S>
where
    S: Service<http::Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = S::Future;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        if let Some(parent) = self.source.current()
            && let Ok(value) = http::HeaderValue::from_str(&parent.to_string())
        {
            request.headers_mut().insert(TRACEPARENT, value);
        }
        self.inner.call(request)
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::{Ready, ready};

    use super::*;

    #[derive(Clone)]
    struct Header;

    impl Service<http::Request<()>> for Header {
        type Response = Option<String>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Infallible>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<()>) -> Self::Future {
            let value = request
                .headers()
                .get(TRACEPARENT)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned);
            ready(Ok(value))
        }
    }

    async fn sent() -> Option<String> {
        let mut service = TraceContext::new(Header, Arc::new(TaskTrace));
        match service.call(http::Request::new(())).await {
            Ok(value) => value,
            Err(never) => match never {},
        }
    }

    #[tokio::test]
    async fn a_task_sends_its_trace_and_other_calls_none() {
        assert_eq!(sent().await, None);
        let parent = fresh().expect("random ids are not zero");
        let inside = scope(parent, sent()).await;
        assert_eq!(inside, Some(parent.to_string()));
        assert!(parent.sampled());
        assert_ne!(fresh(), Some(parent), "each task gets its own trace");
    }
}
