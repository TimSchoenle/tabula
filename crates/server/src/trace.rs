//! Reads the caller's W3C trace context from each task API call.

use std::task::{Context, Poll};

use tabula_proto::trace::{TRACEPARENT, TraceParent};
use tower_layer::Layer;
use tower_service::Service;
use tracing::Instrument as _;
use tracing::instrument::Instrumented;

/// Runs each task API call in a `tabula.rpc` span that carries the caller's trace id.
///
/// The span records the call's path and, when the caller sent a valid `traceparent`, its
/// `trace_id` and `parent_id`, so the server's log lines for a call share the trace id of the
/// worker's. The parsed [`TraceParent`] is also put in the request's extensions, for a host
/// that links it to its own tracer.
///
/// ```ignore
/// tonic::transport::Server::builder()
///     .layer(TraceContextLayer)
///     .add_service(TaskServiceServer::new(api))
/// ```
///
/// A missing or malformed header is ignored: the span has no trace id, and the call goes on.
#[derive(Clone, Copy, Debug, Default)]
pub struct TraceContextLayer;

impl<S> Layer<S> for TraceContextLayer {
    type Service = TraceContext<S>;

    fn layer(&self, inner: S) -> Self::Service {
        TraceContext { inner }
    }
}

/// The service [`TraceContextLayer`] wraps around the server's routes.
#[derive(Clone, Debug)]
pub struct TraceContext<S> {
    inner: S,
}

impl<S, B> Service<http::Request<B>> for TraceContext<S>
where
    S: Service<http::Request<B>>,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Instrumented<S::Future>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: http::Request<B>) -> Self::Future {
        let span = tracing::info_span!(
            "tabula.rpc",
            rpc = request.uri().path(),
            trace_id = tracing::field::Empty,
            parent_id = tracing::field::Empty,
        );
        let parent = request
            .headers()
            .get(TRACEPARENT)
            .and_then(|value| value.to_str().ok())
            .and_then(TraceParent::parse);
        if let Some(parent) = parent {
            span.record("trace_id", parent.trace_id_hex());
            span.record("parent_id", parent.parent_id_hex());
            request.extensions_mut().insert(parent);
        }
        // Entered for the synchronous part of `call` too, not only while the future is polled.
        span.in_scope(|| self.inner.call(request)).instrument(span)
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::{Ready, ready};

    use super::*;

    /// Answers with the trace context it found in the request's extensions.
    #[derive(Clone)]
    struct Echo;

    impl Service<http::Request<()>> for Echo {
        type Response = Option<TraceParent>;
        type Error = Infallible;
        type Future = Ready<Result<Self::Response, Infallible>>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<()>) -> Self::Future {
            ready(Ok(request.extensions().get::<TraceParent>().copied()))
        }
    }

    async fn seen(header: Option<&str>) -> Option<TraceParent> {
        let mut request = http::Request::builder().uri("/tabula.task.v1.TaskService/Claim");
        if let Some(value) = header {
            request = request.header(TRACEPARENT, value);
        }
        let mut service = TraceContextLayer.layer(Echo);
        let request = request.body(()).expect("request");
        match service.call(request).await {
            Ok(parent) => parent,
            Err(never) => match never {},
        }
    }

    #[tokio::test]
    async fn a_valid_traceparent_reaches_the_handler() {
        let value = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01";
        let parent = seen(Some(value)).await.expect("parsed");
        assert_eq!(parent.to_string(), value);
    }

    #[tokio::test]
    async fn a_missing_or_bad_traceparent_is_ignored() {
        assert_eq!(seen(None).await, None);
        assert_eq!(seen(Some("garbage")).await, None);
    }
}
