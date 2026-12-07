//! A section's `extract` over a cursor-paginated processor API, against the scripted transport
//! from `tabula_http::mock` so it runs without a network.
//!
//! ```text
//! cargo run -p tabula-http --example paginate --features testing
//! ```
//!
//! In a host the transport is the host's own HTTP client (`ReqwestTransport` with feature
//! `reqwest`, or any `Transport`), and the settings come from its configuration.

use std::sync::Arc;

use async_trait::async_trait;
use tabula_core::{ExtractContext, JobId, Partition, RowSink, SectionError, SubjectRef};
use tabula_http::mock::{self, MockTransport};
use tabula_http::sources::CursorField;
use tabula_http::{ApiClient, ApiSettings, PageSource, Paginator};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

/// The processor's charges for one customer, minus a field the subject must not receive.
struct Charges(CursorField);

impl PageSource for Charges {
    type Cursor = String;

    fn first(
        &self,
        client: &ApiClient,
        cx: &ExtractContext<'_>,
    ) -> Result<tabula_http::ApiRequest, SectionError> {
        self.0.first(client, cx)
    }

    fn next(
        &self,
        client: &ApiClient,
        cx: &ExtractContext<'_>,
        cursor: &String,
    ) -> Result<tabula_http::ApiRequest, SectionError> {
        self.0.next(client, cx, cursor)
    }

    fn parse(
        &self,
        response: &tabula_http::ApiResponse,
        cursor: Option<&String>,
    ) -> Result<tabula_http::Page<String>, SectionError> {
        self.0.parse(response, cursor)
    }

    fn map(&self, mut item: serde_json::Value) -> Option<serde_json::Value> {
        // An internal risk score is the processor's, not the subject's.
        if let Some(fields) = item.as_object_mut() {
            fields.remove("risk_score");
        }
        Some(item)
    }
}

/// Prints each row; a host's sink is the engine's, writing the export part.
struct Print;

#[async_trait]
impl RowSink for Print {
    async fn push(&mut self, row: serde_json::Value) -> Result<(), SectionError> {
        println!("{row}");
        Ok(())
    }
}

#[tokio::main(flavor = "current_thread")]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // Two pages: the first names a cursor, the second does not.
    let transport = MockTransport::new(|request| {
        let page = if request
            .uri()
            .query()
            .is_some_and(|q| q.contains("cursor=p2"))
        {
            serde_json::json!({ "data": [{ "id": "ch_3", "amount": 700, "risk_score": 4 }] })
        } else {
            serde_json::json!({
                "data": [
                    { "id": "ch_1", "amount": 1200, "risk_score": 12 },
                    { "id": "ch_2", "amount": 300, "risk_score": 1 },
                ],
                "next_cursor": "p2",
            })
        };
        Ok(mock::json(200, &page))
    });
    let client = ApiClient::new(
        "billing",
        ApiSettings::new("https://api.example/v1"),
        Arc::new(transport),
    )?;

    // What the engine hands `Section::extract`.
    let subject = SubjectRef::new("cus_1")?;
    let partition = Partition {
        bounds: serde_json::json!({}),
        cost: 1,
    };
    let cx = ExtractContext::new(
        &subject,
        &partition,
        OffsetDateTime::now_utc(),
        JobId::new(),
        1,
        CancellationToken::new(),
    );

    // The resolved path holds the subject's id; the template is what logs and errors show.
    let source = Charges(
        CursorField::new(
            format!("customers/{}/charges", subject.id()),
            "/customers/{id}/charges",
        )
        .with_items("/data"),
    );
    let rows = Paginator::new(&client, source).run(&cx, &mut Print).await?;
    println!("{rows} rows");
    Ok(())
}
