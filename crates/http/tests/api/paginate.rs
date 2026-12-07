//! The paginator and the three built-in sources.

use std::num::NonZeroU32;

use http::header;
use serde_json::{Value, json};
use tabula_core::SectionErrorKind;
use tabula_http::mock::{self, MockTransport};
use tabula_http::sources::{CursorField, LinkHeader, OffsetLimit};
use tabula_http::{ApiResponse, Page, PageSource, Paginator};

use crate::common::{Fixture, Rows, api_client, query, settings};

fn param(request: &http::Request<bytes::Bytes>, name: &str) -> Option<String> {
    query(request)
        .into_iter()
        .find_map(|(key, value)| (key == name).then_some(value))
}

#[tokio::test]
async fn walks_offset_pages_until_a_short_one() {
    let transport = MockTransport::new(|request| {
        let offset: u64 = param(request, "offset")
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        let items: Vec<Value> = (offset..(offset + 2).min(5))
            .map(|n| json!({ "n": n }))
            .collect();
        Ok(mock::json(200, &json!({ "data": items })))
    });
    let client = api_client(settings(), &transport);
    let source = OffsetLimit::new(
        "customers/cus_1/charges",
        "/customers/{id}/charges",
        NonZeroU32::new(2).expect("non-zero"),
    )
    .with_items("/data");
    let fixture = Fixture::new();
    let mut rows = Rows::default();
    let count = Paginator::new(&client, source)
        .run(&fixture.extract(), &mut rows)
        .await
        .expect("walked");
    assert_eq!(count, 5);
    assert_eq!(rows.0.last(), Some(&json!({ "n": 4 })));
    let offsets: Vec<_> = transport
        .requests()
        .iter()
        .map(|request| param(request, "offset"))
        .collect();
    assert_eq!(
        offsets,
        ["0", "2", "4"].map(|offset| Some(offset.to_owned()))
    );
}

#[tokio::test]
async fn follows_a_cursor_field_and_stops_at_an_empty_token() {
    let transport = MockTransport::new(|request| {
        let body = match param(request, "cursor").as_deref() {
            None => json!({ "data": [1, 2], "next_cursor": "b" }),
            Some("b") => json!({ "data": [], "next_cursor": "c" }),
            Some("c") => json!({ "data": [3], "next_cursor": "" }),
            Some(_) => json!({ "data": [] }),
        };
        Ok(mock::json(200, &body))
    });
    let client = api_client(settings(), &transport);
    let fixture = Fixture::new();
    let mut rows = Rows::default();
    let source = CursorField::new("events", "/events").with_items("/data");
    let count = Paginator::new(&client, source)
        .run(&fixture.extract(), &mut rows)
        .await
        .expect("walked");
    assert_eq!(count, 3);
    assert_eq!(transport.requests().len(), 3);
}

#[tokio::test]
async fn refuses_a_repeated_cursor() {
    let transport = MockTransport::new(|_| {
        Ok(mock::json(
            200,
            &json!({ "data": [1], "next_cursor": "same" }),
        ))
    });
    let client = api_client(settings(), &transport);
    let fixture = Fixture::new();
    let source = CursorField::new("events", "/events").with_items("/data");
    let error = Paginator::new(&client, source)
        .run(&fixture.extract(), &mut Rows::default())
        .await
        .expect_err("loops");
    assert_eq!(error.kind, SectionErrorKind::Permanent);
    assert_eq!(error.message, "billing: /events repeated a cursor");
}

fn linked(next: Option<&str>, items: &Value) -> http::Response<bytes::Bytes> {
    let mut response = mock::json(200, items);
    if let Some(next) = next {
        response.headers_mut().insert(
            header::LINK,
            format!("<{next}>; rel=\"next\"")
                .parse()
                .expect("valid header"),
        );
    }
    response
}

#[tokio::test]
async fn follows_link_headers_on_the_origin_only() {
    let transport = MockTransport::new(|request| {
        Ok(match request.uri().path() {
            "/v1/tickets" => linked(Some("/v1/tickets/page2"), &json!([1])),
            _ => linked(None, &json!([2])),
        })
    });
    let client = api_client(settings(), &transport);
    let fixture = Fixture::new();
    let mut rows = Rows::default();
    Paginator::new(&client, LinkHeader::new("tickets", "/tickets"))
        .run(&fixture.extract(), &mut rows)
        .await
        .expect("walked");
    assert_eq!(rows.0, vec![json!(1), json!(2)]);

    let transport =
        MockTransport::new(|_| Ok(linked(Some("https://evil.example/v1/tickets"), &json!([1]))));
    let client = api_client(settings(), &transport);
    let error = Paginator::new(&client, LinkHeader::new("tickets", "/tickets"))
        .run(&fixture.extract(), &mut Rows::default())
        .await
        .expect_err("off origin");
    assert_eq!(error.kind, SectionErrorKind::Permanent);
    assert_eq!(transport.requests().len(), 1);
}

#[tokio::test]
async fn bounds_pages_and_items() {
    let transport = MockTransport::new(|request| {
        let n: u64 = param(request, "offset")
            .and_then(|value| value.parse().ok())
            .unwrap_or(0);
        Ok(mock::json(200, &json!([n, n + 1])))
    });
    let fixture = Fixture::new();
    let two = NonZeroU32::new(2).expect("non-zero");
    let client = api_client(
        settings().with_max_pages(NonZeroU32::new(3).expect("non-zero")),
        &transport,
    );
    let error = Paginator::new(&client, OffsetLimit::new("items", "/items", two))
        .run(&fixture.extract(), &mut Rows::default())
        .await
        .expect_err("endless");
    assert_eq!(error.message, "billing: more than 3 pages in one partition");

    let client = api_client(
        settings().with_max_items_per_page(NonZeroU32::new(1).expect("non-zero")),
        &transport,
    );
    let error = Paginator::new(&client, OffsetLimit::new("items", "/items", two))
        .run(&fixture.extract(), &mut Rows::default())
        .await
        .expect_err("too many items");
    assert_eq!(
        error.message,
        "billing: /items returned more than 1 items in one page"
    );
}

#[tokio::test(start_paused = true)]
async fn recovers_from_a_throttled_page_within_the_budget() {
    let calls = std::sync::atomic::AtomicU32::new(0);
    let transport = MockTransport::new(move |request| {
        let call = calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if call == 1 {
            return Ok(mock::status(429));
        }
        Ok(match param(request, "cursor") {
            None => mock::json(200, &json!({ "data": [1], "next_cursor": "b" })),
            Some(_) => mock::json(200, &json!({ "data": [2] })),
        })
    });
    let client = api_client(settings(), &transport);
    let fixture = Fixture::new();
    let mut rows = Rows::default();
    let source = CursorField::new("events", "/events").with_items("/data");
    Paginator::new(&client, source)
        .run(&fixture.extract(), &mut rows)
        .await
        .expect("recovered");
    assert_eq!(rows.0, vec![json!(1), json!(2)]);
    assert_eq!(transport.requests().len(), 3);
}

/// A source that drops a field the subject must not receive.
struct Redacting(CursorField);

impl PageSource for Redacting {
    type Cursor = String;

    fn first(
        &self,
        client: &tabula_http::ApiClient,
        cx: &tabula_core::ExtractContext<'_>,
    ) -> Result<tabula_http::ApiRequest, tabula_core::SectionError> {
        self.0.first(client, cx)
    }

    fn next(
        &self,
        client: &tabula_http::ApiClient,
        cx: &tabula_core::ExtractContext<'_>,
        cursor: &String,
    ) -> Result<tabula_http::ApiRequest, tabula_core::SectionError> {
        self.0.next(client, cx, cursor)
    }

    fn parse(
        &self,
        response: &ApiResponse,
        cursor: Option<&String>,
    ) -> Result<Page<String>, tabula_core::SectionError> {
        self.0.parse(response, cursor)
    }

    fn map(&self, mut item: Value) -> Option<Value> {
        let object = item.as_object_mut()?;
        object.remove("agent_notes");
        (!object.contains_key("internal")).then_some(item)
    }
}

#[tokio::test]
async fn maps_items_before_the_sink() {
    let transport = MockTransport::new(|_| {
        Ok(mock::json(
            200,
            &json!([
                { "id": 1, "agent_notes": "about someone else" },
                { "id": 2, "internal": true },
            ]),
        ))
    });
    let client = api_client(settings(), &transport);
    let fixture = Fixture::new();
    let mut rows = Rows::default();
    let count = Paginator::new(&client, Redacting(CursorField::new("tickets", "/tickets")))
        .run(&fixture.extract(), &mut rows)
        .await
        .expect("walked");
    assert_eq!(count, 1);
    assert_eq!(rows.0, vec![json!({ "id": 1 })]);
}

#[tokio::test]
async fn refuses_a_body_without_the_item_list() {
    let transport = MockTransport::new(|_| Ok(mock::json(200, &json!({ "data": "nope" }))));
    let client = api_client(settings(), &transport);
    let fixture = Fixture::new();
    let error = Paginator::new(&client, CursorField::new("x", "/x").with_items("/data"))
        .run(&fixture.extract(), &mut Rows::default())
        .await
        .expect_err("not a list");
    assert_eq!(
        error.message,
        "billing: GET /x: response has no item list at \"/data\""
    );
}
