//! Shared fixtures: a client over a scripted transport, contexts and a collecting sink.

use std::sync::Arc;

use async_trait::async_trait;
use tabula_core::{
    EraseContext, ExtractContext, JobId, Partition, RowSink, SectionError, SubjectRef,
};
use tabula_http::mock::MockTransport;
use tabula_http::{ApiClient, ApiSettings, RetrySettings};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

pub(crate) const BASE: &str = "https://api.example/v1";

pub(crate) fn settings() -> ApiSettings {
    ApiSettings::new(BASE).with_retries(RetrySettings::new(
        3,
        std::time::Duration::from_millis(10),
        std::time::Duration::from_millis(100),
    ))
}

pub(crate) fn api_client(settings: ApiSettings, transport: &MockTransport) -> ApiClient {
    ApiClient::new("billing", settings, Arc::new(transport.clone())).expect("valid settings")
}

pub(crate) struct Fixture {
    pub(crate) subject: SubjectRef,
    pub(crate) partition: Partition,
    pub(crate) job: JobId,
}

impl Fixture {
    pub(crate) fn new() -> Self {
        Self {
            subject: SubjectRef::new("subject-1").expect("valid subject"),
            partition: Partition {
                bounds: serde_json::json!({}),
                cost: 1,
            },
            job: JobId::new(),
        }
    }

    pub(crate) fn extract(&self) -> ExtractContext<'_> {
        ExtractContext::new(
            &self.subject,
            &self.partition,
            OffsetDateTime::UNIX_EPOCH,
            self.job,
            1,
            CancellationToken::new(),
        )
    }

    pub(crate) fn erase(&self, attempt: u32) -> EraseContext<'_> {
        EraseContext::new(
            &self.subject,
            OffsetDateTime::UNIX_EPOCH,
            self.job,
            attempt,
            CancellationToken::new(),
        )
    }
}

#[derive(Default)]
pub(crate) struct Rows(pub(crate) Vec<serde_json::Value>);

#[async_trait]
impl RowSink for Rows {
    async fn push(&mut self, row: serde_json::Value) -> Result<(), SectionError> {
        self.0.push(row);
        Ok(())
    }
}

/// The query of a recorded request as `(key, value)` pairs.
pub(crate) fn query(request: &http::Request<bytes::Bytes>) -> Vec<(String, String)> {
    url::Url::parse(&request.uri().to_string())
        .expect("absolute URI")
        .query_pairs()
        .into_owned()
        .collect()
}
