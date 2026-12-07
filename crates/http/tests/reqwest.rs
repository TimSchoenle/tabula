//! `ReqwestTransport` against a one-shot HTTP/1.1 server on the loopback interface.

use std::sync::Arc;
use std::time::Duration;

use http::{Method, StatusCode, header};
use tabula_core::SectionErrorKind;
use tabula_http::{ApiClient, ApiSettings, ReqwestTransport, RetrySettings, TransportErrorKind};
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;

/// Accepts one connection, answers it with `response` and returns the raw request it read.
async fn serve_once(response: &'static str) -> (String, JoinHandle<String>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let base = format!("http://{}/v1", listener.local_addr().expect("address"));
    let server = tokio::spawn(async move {
        let (mut socket, _) = listener.accept().await.expect("accept");
        let mut request = Vec::new();
        let mut buffer = [0_u8; 4096];
        // The head, then as much body as `Content-Length` announces.
        loop {
            let read = socket.read(&mut buffer).await.expect("read");
            request.extend_from_slice(&buffer[..read]);
            let text = String::from_utf8_lossy(&request);
            if let Some(end) = text.find("\r\n\r\n") {
                let length = text[..end]
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())?
                    })
                    .unwrap_or(0);
                if request.len() >= end + 4 + length {
                    break;
                }
            }
            if read == 0 {
                break;
            }
        }
        socket.write_all(response.as_bytes()).await.expect("write");
        socket.shutdown().await.expect("shutdown");
        String::from_utf8_lossy(&request).into_owned()
    });
    (base, server)
}

fn api_client(base: &str) -> ApiClient {
    let transport = ReqwestTransport::new(ReqwestTransport::builder().build().expect("client"));
    let settings = ApiSettings::new(base)
        .with_timeout(Duration::from_secs(5))
        .with_retries(RetrySettings::new(
            0,
            Duration::from_millis(10),
            Duration::from_millis(10),
        ));
    ApiClient::new("billing", settings, Arc::new(transport)).expect("valid settings")
}

#[tokio::test]
async fn sends_the_request_and_streams_the_body_back() {
    let (base, server) = serve_once(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 13\r\n\
         Connection: close\r\n\r\n{\"data\":[1]}\n",
    )
    .await;
    let client = api_client(&base);
    let request = client
        .request(
            Method::POST,
            "customers/cus_1/search",
            "/customers/{id}/search",
        )
        .expect("request")
        .header(
            header::AUTHORIZATION,
            http::HeaderValue::from_static("Bearer host-token"),
        )
        .json(&serde_json::json!({ "q": "x" }));
    let response = client.send(request).await.expect("answered");
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.json().expect("json"),
        serde_json::json!({ "data": [1] })
    );

    let seen = server.await.expect("server");
    assert!(
        seen.starts_with("POST /v1/customers/cus_1/search HTTP/1.1\r\n"),
        "{seen}"
    );
    let lower = seen.to_ascii_lowercase();
    assert!(lower.contains("authorization: bearer host-token"), "{seen}");
    assert!(lower.contains("content-type: application/json"), "{seen}");
    assert!(seen.ends_with(r#"{"q":"x"}"#), "{seen}");
}

#[tokio::test]
async fn leaves_redirects_to_the_client() {
    let (base, server) = serve_once(
        "HTTP/1.1 302 Found\r\nLocation: https://evil.example/steal\r\nContent-Length: 0\r\n\
         Connection: close\r\n\r\n",
    )
    .await;
    let client = api_client(&base);
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let response = client.execute(request).await.expect("answered");
    assert_eq!(response.status(), StatusCode::FOUND);
    server.await.expect("server");
}

#[tokio::test]
async fn reports_a_refused_connection_as_a_transient_connect_failure() {
    // Bind and drop, so the port is very likely closed.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    drop(listener);

    let transport = ReqwestTransport::new(ReqwestTransport::builder().build().expect("client"));
    let request = http::Request::get(format!("http://{address}/v1/items"))
        .body(bytes::Bytes::new())
        .expect("request");
    let Err(error) = tabula_http::Transport::send(&transport, request).await else {
        panic!("nothing listens, yet a response arrived");
    };
    assert_eq!(error.kind(), TransportErrorKind::Connect);
    let source = std::error::Error::source(&error).map_or_else(String::new, ToString::to_string);
    assert!(
        !source.contains("/v1/items"),
        "the URL is stripped: {source}"
    );

    let client = api_client(&format!("http://{address}/v1"));
    let request = client
        .request(Method::GET, "items", "/items")
        .expect("request");
    let error = client.send(request).await.expect_err("nothing listens");
    assert_eq!(error.kind, SectionErrorKind::Transient);
}

#[tokio::test]
async fn reports_a_body_that_breaks_off_and_a_client_timeout() {
    // Announces ten bytes, sends three, then closes.
    let (base, server) =
        serve_once("HTTP/1.1 200 OK\r\nContent-Length: 10\r\nConnection: close\r\n\r\nabc").await;
    let transport = ReqwestTransport::new(ReqwestTransport::builder().build().expect("client"));
    let request = http::Request::get(format!("{base}/items"))
        .body(bytes::Bytes::new())
        .expect("request");
    let Ok(response) = tabula_http::Transport::send(&transport, request).await else {
        panic!("the head arrived");
    };
    let mut body = response.into_body();
    let mut kinds = Vec::new();
    while let Some(chunk) = futures::StreamExt::next(&mut body).await {
        if let Err(error) = chunk {
            kinds.push(error.kind());
        }
    }
    assert_eq!(kinds, vec![TransportErrorKind::Body]);
    server.await.expect("server");

    // Accepts and never answers.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let address = listener.local_addr().expect("address");
    let silent = tokio::spawn(async move {
        let (socket, _) = listener.accept().await.expect("accept");
        tokio::time::sleep(Duration::from_secs(5)).await;
        drop(socket);
    });
    let transport = ReqwestTransport::new(
        ReqwestTransport::builder()
            .timeout(Duration::from_millis(100))
            .build()
            .expect("client"),
    );
    let request = http::Request::get(format!("http://{address}/v1/items"))
        .body(bytes::Bytes::new())
        .expect("request");
    let Err(error) = tabula_http::Transport::send(&transport, request).await else {
        panic!("nothing answers, yet a response arrived");
    };
    assert_eq!(error.kind(), TransportErrorKind::Timeout);
    silent.abort();
}

#[test]
fn debug_output_leaves_out_the_client_and_its_default_headers() {
    let mut headers = http::HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        http::HeaderValue::from_static("Bearer host-token"),
    );
    let transport = ReqwestTransport::new(
        ReqwestTransport::builder()
            .default_headers(headers)
            .build()
            .expect("client"),
    );
    let shown = format!("{transport:?}");
    assert!(!shown.contains("host-token"), "{shown}");
    assert!(shown.starts_with("ReqwestTransport"), "{shown}");
}
