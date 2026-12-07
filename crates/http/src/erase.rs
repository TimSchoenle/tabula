//! Erasure through a processor's API, in the three shapes processors offer.
//!
//! [`ApiEraser`] is a ready [`SectionEraser`]; the functions next to it are the same steps for a
//! host that writes its own.

use std::fmt;
use std::time::{Duration, SystemTime};

use async_trait::async_trait;
use http::{HeaderValue, StatusCode};
use tabula_core::{EraseContext, Partition, SectionEraser, SectionError};

use crate::classify::retry_after;
use crate::client::{ApiClient, ApiRequest, ApiResponse};
use crate::sources::items_at;

/// The key the erasure helpers send in the configured idempotency header.
///
/// It is made of the job and the section, so every replay of the same erasure sends the same key
/// and a processor that honours it starts one erasure, not one per attempt.
#[must_use]
pub fn idempotency_key(section: &str, cx: &EraseContext<'_>) -> String {
    format!("tabula-{}-{section}", cx.job)
}

/// Adds the configured idempotency header to `request`, keyed by [`idempotency_key`]. Without a
/// configured header the request is returned unchanged.
///
/// # Errors
/// A permanent [`SectionError`] when the key is not a valid header value, which happens only for
/// a section name with control characters.
pub fn with_idempotency_key(
    client: &ApiClient,
    cx: &EraseContext<'_>,
    request: ApiRequest,
) -> Result<ApiRequest, SectionError> {
    let Some(name) = client.idempotency_header() else {
        return Ok(request);
    };
    let value = HeaderValue::from_str(&idempotency_key(client.section(), cx)).map_err(|_| {
        SectionError::permanent(format!(
            "{}: idempotency key is not a valid header value",
            client.section()
        ))
    })?;
    Ok(request.header(name.clone(), value))
}

const fn gone(status: StatusCode) -> bool {
    matches!(status, StatusCode::NOT_FOUND | StatusCode::GONE)
}

/// A synchronous delete (`DELETE /customers/{id}`): 1 for a 2xx, 0 for 404 or 410, so a replay
/// after the record went is not an error.
///
/// # Errors
/// The client's error, or the [`classify`](crate::classify()) error of any other status.
pub async fn delete(client: &ApiClient, request: ApiRequest) -> Result<u64, SectionError> {
    let response = client.execute(request).await?;
    if gone(response.status()) {
        return Ok(0);
    }
    response.classify()?;
    Ok(1)
}

/// Whether a lookup finds nothing: 404 or 410, or, with `items` set, a 2xx whose list at that
/// JSON pointer is empty. A 2xx without `items` means the record is still there.
///
/// # Errors
/// The client's error, the [`classify`](crate::classify()) error of any other status, or a
/// permanent one when the list is missing.
pub async fn is_gone(
    client: &ApiClient,
    request: ApiRequest,
    items: Option<&str>,
) -> Result<bool, SectionError> {
    let response = client.execute(request).await?;
    if gone(response.status()) {
        return Ok(true);
    }
    response.classify()?;
    match items {
        Some(pointer) => Ok(items_at(&response, pointer)?.is_empty()),
        None => Ok(false),
    }
}

/// One round of a delete by query.
///
/// Lists a page of the subject's records, deletes each by the id at `id` (a JSON pointer into
/// each item), and returns how many it deleted. The runtime calls the eraser until it returns 0,
/// so an empty list ends the erasure.
///
/// # Errors
/// The client's error, a permanent one for an item without a string or number id, or the first
/// failed delete's error.
pub async fn delete_page<F>(
    client: &ApiClient,
    list: ApiRequest,
    items: &str,
    id: &str,
    delete_one: F,
) -> Result<u64, SectionError>
where
    F: Fn(&str) -> Result<ApiRequest, SectionError>,
{
    let response = client.send(list).await?;
    let mut deleted = 0;
    for item in items_at(&response, items)? {
        let key = match item.pointer(id) {
            Some(serde_json::Value::String(key)) => key.clone(),
            Some(serde_json::Value::Number(key)) => key.to_string(),
            _ => {
                return Err(SectionError::permanent(format!(
                    "{}: item without an id at {id:?}",
                    response.endpoint()
                )));
            }
        };
        deleted += delete(client, delete_one(&key)?).await?;
    }
    Ok(deleted)
}

/// Where a processor's asynchronous erasure job stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum JobState {
    /// Still running.
    Pending,
    /// Finished: the data is gone.
    Done,
    /// Finished without erasing.
    Failed,
}

/// Starts an asynchronous erasure job once.
///
/// The request carries the idempotency key (see [`with_idempotency_key`]), so a replay reuses
/// the processor's job. Any 2xx, or a 409 from a processor that reports a duplicate key that
/// way, counts as started.
///
/// # Errors
/// The client's error, or the [`classify`](crate::classify()) error of any other status.
pub async fn start_job(
    client: &ApiClient,
    cx: &EraseContext<'_>,
    request: ApiRequest,
) -> Result<(), SectionError> {
    let request = with_idempotency_key(client, cx, request)?;
    let response = client.execute(request).await?;
    if response.status() == StatusCode::CONFLICT {
        return Ok(());
    }
    response.classify()
}

/// Polls an asynchronous erasure job: `Ok(true)` once done, a not-ready deferral while pending
/// (after the response's `Retry-After`, else `interval`), which spends no attempt.
///
/// # Errors
/// The client's error, `state`'s error, [`SectionError::not_ready`] while pending, or a
/// permanent one when the job failed.
pub async fn poll_job<F>(
    client: &ApiClient,
    request: ApiRequest,
    state: F,
    interval: Duration,
) -> Result<bool, SectionError>
where
    F: Fn(&ApiResponse) -> Result<JobState, SectionError>,
{
    let response = client.send(request).await?;
    match state(&response)? {
        JobState::Done => Ok(true),
        JobState::Pending => Err(SectionError::not_ready(
            format!("{}: erasure job still running", response.endpoint()),
            retry_after(response.headers(), SystemTime::now()).unwrap_or(interval),
        )),
        JobState::Failed => Err(SectionError::permanent(format!(
            "{}: the processor reported the erasure job failed",
            response.endpoint()
        ))),
    }
}

/// Builds a request for the subject in `cx`.
pub type RequestFn =
    Box<dyn Fn(&ApiClient, &EraseContext<'_>) -> Result<ApiRequest, SectionError> + Send + Sync>;
/// Builds a request for one record id of the subject in `cx`.
pub type RecordRequestFn = Box<
    dyn Fn(&ApiClient, &EraseContext<'_>, &str) -> Result<ApiRequest, SectionError> + Send + Sync,
>;
/// Reads a job's state from a poll response.
pub type JobStateFn = Box<dyn Fn(&ApiResponse) -> Result<JobState, SectionError> + Send + Sync>;

/// Which of the three shapes the processor offers, and how its requests are built.
pub struct EraseShape {
    kind: Kind,
}

enum Kind {
    Delete {
        delete: RequestFn,
        lookup: RequestFn,
        items: Option<String>,
    },
    ByQuery {
        list: RequestFn,
        items: String,
        id: String,
        delete: RecordRequestFn,
    },
    Job {
        start: RequestFn,
        poll: RequestFn,
        state: JobStateFn,
        interval: Duration,
    },
}

impl fmt::Debug for EraseShape {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.kind {
            Kind::Delete { .. } => "EraseShape::Delete",
            Kind::ByQuery { .. } => "EraseShape::ByQuery",
            Kind::Job { .. } => "EraseShape::Job",
        })
    }
}

impl EraseShape {
    /// A synchronous delete. `erase` sends `delete` once, under the idempotency key, and
    /// accepts 2xx, 404 and 410; `verify_erased` sends `lookup`, which must answer 404 or 410,
    /// or, with `items`, a list that is empty at that JSON pointer.
    pub fn delete<D, L>(delete: D, lookup: L, items: Option<String>) -> Self
    where
        D: Fn(&ApiClient, &EraseContext<'_>) -> Result<ApiRequest, SectionError>
            + Send
            + Sync
            + 'static,
        L: Fn(&ApiClient, &EraseContext<'_>) -> Result<ApiRequest, SectionError>
            + Send
            + Sync
            + 'static,
    {
        Self {
            kind: Kind::Delete {
                delete: Box::new(delete),
                lookup: Box::new(lookup),
                items,
            },
        }
    }

    /// A batch delete by query. `erase` lists a page with `list`, deletes each item by its id at
    /// `id` with `delete`, and reports the count, so the runtime asks again until a page lists
    /// nothing or every delete answers 404 or 410; `verify_erased` sends `list` again, whose
    /// list at `items` must be empty. A processor whose list lags its deletes is asked again
    /// until it catches up, within the section's timeout.
    pub fn by_query<L, D>(
        list: L,
        items: impl Into<String>,
        id: impl Into<String>,
        delete: D,
    ) -> Self
    where
        L: Fn(&ApiClient, &EraseContext<'_>) -> Result<ApiRequest, SectionError>
            + Send
            + Sync
            + 'static,
        D: Fn(&ApiClient, &EraseContext<'_>, &str) -> Result<ApiRequest, SectionError>
            + Send
            + Sync
            + 'static,
    {
        Self {
            kind: Kind::ByQuery {
                list: Box::new(list),
                items: items.into(),
                id: id.into(),
                delete: Box::new(delete),
            },
        }
    }

    /// An asynchronous erasure job. `erase` starts it with `start` under the idempotency key
    /// and reports 0; `verify_erased` sends `poll` and reads it with `state`, deferring the task
    /// while the job runs (by the response's `Retry-After`, else `interval`) until the job's
    /// deadline. Nothing is stored locally, so `poll` must find the job from the subject or the
    /// key alone.
    pub fn job<S, P, R>(start: S, poll: P, state: R, interval: Duration) -> Self
    where
        S: Fn(&ApiClient, &EraseContext<'_>) -> Result<ApiRequest, SectionError>
            + Send
            + Sync
            + 'static,
        P: Fn(&ApiClient, &EraseContext<'_>) -> Result<ApiRequest, SectionError>
            + Send
            + Sync
            + 'static,
        R: Fn(&ApiResponse) -> Result<JobState, SectionError> + Send + Sync + 'static,
    {
        Self {
            kind: Kind::Job {
                start: Box::new(start),
                poll: Box::new(poll),
                state: Box::new(state),
                interval,
            },
        }
    }
}

/// A [`SectionEraser`] for data a processor holds, erased and verified through its API.
///
/// Pair it with a section whose [`erase_policy`](tabula_core::Section::erase_policy) is
/// [`ErasePolicy::Processor`](tabula_core::ErasePolicy::Processor).
#[derive(Debug)]
pub struct ApiEraser {
    client: ApiClient,
    shape: EraseShape,
    after: Vec<&'static str>,
}

impl ApiEraser {
    /// An eraser for the section [`ApiClient::section`] names.
    #[must_use]
    pub const fn new(client: ApiClient, shape: EraseShape) -> Self {
        Self {
            client,
            shape,
            after: Vec::new(),
        }
    }

    /// Sections whose erasure must finish first, as [`SectionEraser::after`].
    #[must_use]
    pub fn with_after(mut self, after: &[&'static str]) -> Self {
        self.after = after.to_vec();
        self
    }
}

#[async_trait]
impl SectionEraser for ApiEraser {
    fn name(&self) -> &str {
        self.client.section()
    }

    fn after(&self) -> &[&str] {
        &self.after
    }

    async fn erase(&self, cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        let client = &self.client;
        match &self.shape.kind {
            Kind::Delete { delete: build, .. } => {
                let request = with_idempotency_key(client, cx, build(client, cx)?)?;
                // One delete per erasure, reported as 0: the runtime repeats `erase` until it
                // returns 0, and a processor that answers 2xx for a missing record would
                // otherwise be asked forever. `verify_erased` confirms the record went.
                delete(client, request).await?;
                Ok(0)
            }
            Kind::ByQuery {
                list,
                items,
                id,
                delete: build,
            } => {
                delete_page(client, list(client, cx)?, items, id, |key| {
                    build(client, cx, key)
                })
                .await
            }
            Kind::Job { start, .. } => {
                start_job(client, cx, start(client, cx)?).await?;
                Ok(0)
            }
        }
    }

    async fn verify_erased(&self, cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        let client = &self.client;
        match &self.shape.kind {
            Kind::Delete { lookup, items, .. } => {
                is_gone(client, lookup(client, cx)?, items.as_deref()).await
            }
            Kind::ByQuery { list, items, .. } => {
                is_gone(client, list(client, cx)?, Some(items)).await
            }
            Kind::Job {
                poll,
                state,
                interval,
                ..
            } => poll_job(client, poll(client, cx)?, state, *interval).await,
        }
    }
}
