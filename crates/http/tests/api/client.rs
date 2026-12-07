//! The client: origin pinning, limits, retries, redirects and the rate limiter.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};

use http::{Method, StatusCode, header};
use serde_json::json;
use tabula_core::SectionErrorKind;
use tabula_http::mock::{self, MockTransport};
use tabula_http::{ApiClient, ApiSettings, InvalidApiSettings, RateSettings, TransportError};

use crate::common::{BASE, api_client, settings};

fn counting(answers: Vec<http::Response<bytes::Bytes>>) -> (MockTransport, Arc<AtomicU32>) {
    let calls = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&calls);
    let answers = std::sync::Mutex::new(answers.into_iter());
    let transport = MockTransport::new(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        Ok(answers
            .lock()
            .expect("unpoisoned")
            .next()
            .unwrap_or_else(|| mock::status(200)))
    });
    (transport, calls)
}

#[test]
fn refuses_settings_it_cannot_use() {
    let transport = MockTransport::new(|_| Ok(mock::status(200)));
    for (url, expected) in [
        ("not a url", true),
        ("ftp://api.example", true),
        ("https://user:pw@api.example", true),
        ("https://api.example/?key=1", true),
        ("https://api.example/v1", false),
        ("http://localhost:8080", false),
    ] {
        let result = ApiClient::new(
            "billing",
            ApiSettings::new(url),
            Arc::new(transport.clone()),
        );
        assert_eq!(result.is_err(), expected, "{url}");
    }
    let zero = ApiSettings::new(BASE).with_timeout(Duration::ZERO);
    assert_eq!(zero.validate(), Err(InvalidApiSettings::Zero("timeout")));
    let header = ApiSettings::new(BASE).with_idempotency_header(Some("bad header".to_owned()));
    assert_eq!(
        header.validate(),
        Err(InvalidApiSettings::IdempotencyHeader)
    );
}

#[tokio::test]
async fn resolves_paths_under_the_base_and_pins_the_origin() {
    let transport = MockTransport::new(|_| Ok(mock::status(200)));
    let client = api_client(settings(), &transport);
    let url = client
        .url("/customers/42", "/customers/{id}")
        .expect("resolves");
    assert_eq!(url.as_str(), "https://api.example/v1/customers/42");
    let url = client
        .url("customers/42", "/customers/{id}")
        .expect("resolves");
    assert_eq!(url.as_str(), "https://api.example/v1/customers/42");
    // Leading slashes are trimmed, so a scheme-relative path stays under the base.
    let url = client.url("//evil.example/x", "/x").expect("resolves");
    assert_eq!(url.as_str(), "https://api.example/v1/evil.example/x");
    for elsewhere in [
        "https://evil.example/v1/customers/42",
        "http://api.example/v1/x",
        "https://api.example:8443/v1/x",
    ] {
        let error = client.url(elsewhere, "/x").expect_err(elsewhere);
        assert_eq!(error.kind, SectionErrorKind::Permanent);
        assert!(!error.message.contains("evil"), "{}", error.message);
    }
    assert!(transport.requests().is_empty());
}

#[tokio::test(start_paused = true)]
async fn retries_idempotent_requests_within_the_attempt() {
    let (transport, calls) = counting(vec![
        mock::status(503),
        mock::status(429),
        mock::status(200),
    ]);
    let client = api_client(settings(), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let response = client.send(request).await.expect("recovers");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(calls.load(Ordering::SeqCst), 3);
}

#[tokio::test(start_paused = true)]
async fn gives_up_after_the_retry_budget_with_a_transient_error() {
    let (transport, calls) = counting(vec![mock::status(503); 10]);
    let client = api_client(settings(), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let error = client.send(request).await.expect_err("exhausted");
    assert_eq!(error.kind, SectionErrorKind::Transient);
    assert_eq!(error.message, "billing: GET /items answered 503");
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[tokio::test(start_paused = true)]
async fn does_not_retry_a_post_without_an_idempotency_key() {
    let (transport, calls) = counting(vec![mock::status(503), mock::status(200)]);
    let client = api_client(settings(), &transport);
    let request = client
        .request(Method::POST, "items", "/items")
        .expect("request");
    client.send(request).await.expect_err("not retried");
    assert_eq!(calls.load(Ordering::SeqCst), 1);

    let (transport, calls) = counting(vec![mock::status(503), mock::status(200)]);
    let client = api_client(settings(), &transport);
    let request = client
        .request(Method::POST, "items", "/items")
        .expect("request")
        .header(
            http::HeaderName::from_static("idempotency-key"),
            http::HeaderValue::from_static("k"),
        );
    client.send(request).await.expect("retried under its key");
    assert_eq!(calls.load(Ordering::SeqCst), 2);
}

#[tokio::test(start_paused = true)]
async fn hands_a_long_retry_after_back_to_the_engine() {
    let throttled = http::Response::builder()
        .status(429)
        .header(header::RETRY_AFTER, "120")
        .body(bytes::Bytes::new())
        .expect("valid response");
    let (transport, calls) = counting(vec![throttled]);
    let client = api_client(settings(), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let started = tokio::time::Instant::now();
    let error = client.send(request).await.expect_err("throttled");
    assert_eq!(error.retry_after, Some(Duration::from_secs(120)));
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    assert!(started.elapsed() < Duration::from_secs(1));
}

#[tokio::test(start_paused = true)]
async fn retries_transport_failures() {
    let calls = Arc::new(AtomicU32::new(0));
    let seen = Arc::clone(&calls);
    let transport = MockTransport::new(move |_| {
        seen.fetch_add(1, Ordering::SeqCst);
        Err(TransportError::new(
            tabula_http::TransportErrorKind::Connect,
        ))
    });
    let client = api_client(settings(), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let error = client.send(request).await.expect_err("unreachable");
    assert_eq!(error.kind, SectionErrorKind::Transient);
    assert_eq!(error.message, "billing: GET /items: connection failed");
    assert_eq!(calls.load(Ordering::SeqCst), 4);
}

#[tokio::test]
async fn refuses_a_body_over_the_limit() {
    let transport = MockTransport::new(|_| Ok(mock::json(200, &json!({ "data": "x".repeat(64) }))));
    let client = api_client(settings().with_max_body_bytes(32), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let error = client.send(request).await.expect_err("too large");
    assert_eq!(error.kind, SectionErrorKind::Permanent);
    assert_eq!(
        error.message,
        "billing: GET /items: response body exceeds 32 bytes"
    );
}

fn redirect(location: &'static str) -> http::Response<bytes::Bytes> {
    http::Response::builder()
        .status(302)
        .header(header::LOCATION, location)
        .body(bytes::Bytes::new())
        .expect("valid response")
}

#[tokio::test]
async fn follows_same_origin_redirects_only_when_allowed() {
    let (transport, _) = counting(vec![redirect("/v1/elsewhere"), mock::status(200)]);
    let client = api_client(settings(), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let error = client.send(request).await.expect_err("not followed");
    assert!(
        error
            .message
            .ends_with("answered 302: redirect not followed")
    );

    let (transport, _) = counting(vec![redirect("/v1/elsewhere"), mock::status(200)]);
    let client = api_client(settings().with_follow_redirects(true), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let response = client.send(request).await.expect("followed");
    assert_eq!(response.url().as_str(), "https://api.example/v1/elsewhere");

    let (transport, calls) = counting(vec![redirect("https://evil.example/steal")]);
    let client = api_client(settings().with_follow_redirects(true), &transport);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let error = client.send(request).await.expect_err("off origin");
    assert_eq!(error.kind, SectionErrorKind::Permanent);
    assert_eq!(calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn paces_requests_with_the_rate_limiter() {
    let transport = MockTransport::new(|_| Ok(mock::status(200)));
    let rate = RateSettings::new(
        NonZeroU32::new(20).expect("non-zero"),
        NonZeroU32::new(1).expect("non-zero"),
    );
    let client = api_client(settings().with_rate(Some(rate)), &transport);
    let started = Instant::now();
    for _ in 0..4 {
        let request = client
            .request(Method::GET, "items", "/items")
            .expect("request");
        client.send(request).await.expect("sent");
    }
    // One at once, then three at 50 ms intervals.
    assert!(
        started.elapsed() >= Duration::from_millis(140),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn takes_a_rate_limit_token_for_every_redirect_hop() {
    let (transport, calls) = counting(vec![
        redirect("/v1/elsewhere"),
        mock::status(200),
        redirect("/v1/elsewhere"),
        mock::status(200),
    ]);
    let rate = RateSettings::new(
        NonZeroU32::new(20).expect("non-zero"),
        NonZeroU32::new(1).expect("non-zero"),
    );
    let client = api_client(
        settings().with_rate(Some(rate)).with_follow_redirects(true),
        &transport,
    );
    let started = Instant::now();
    for _ in 0..2 {
        let request = client
            .request(Method::GET, "items", "/items")
            .expect("request");
        client.send(request).await.expect("followed");
    }
    assert_eq!(calls.load(Ordering::SeqCst), 4);
    // Four wire requests: one at once, then three at 50 ms intervals.
    assert!(
        started.elapsed() >= Duration::from_millis(140),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn debug_output_leaves_out_subject_data() {
    let transport = MockTransport::new(|_| Ok(mock::status(200)));
    let client = api_client(settings(), &transport);
    let request = client
        .request(
            Method::POST,
            "customers/alice@example.test",
            "/customers/{id}",
        )
        .expect("request")
        .query(&[("email", "alice@example.test")])
        .header(
            header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer secret-token"),
        )
        .json(&json!({ "email": "alice@example.test" }));
    let shown = format!("{request:?}");
    assert!(!shown.contains("alice"), "{shown}");
    assert!(!shown.contains("secret-token"), "{shown}");
    assert!(shown.contains("/customers/{id}"), "{shown}");

    let error = TransportError::with_source(
        tabula_http::TransportErrorKind::Connect,
        std::io::Error::other("connect to https://api.example/v1/customers/alice@example.test"),
    );
    assert!(!format!("{error:?}").contains("alice"));

    let page = tabula_http::Page {
        items: vec![json!({ "email": "alice@example.test" })],
        next: Some("alice@example.test".to_owned()),
    };
    assert!(!format!("{page:?}").contains("alice"));

    let source = tabula_http::sources::CursorField::new(
        "customers/alice@example.test/charges",
        "/customers/{id}/charges",
    );
    assert!(!format!("{source:?}").contains("alice"));
}
