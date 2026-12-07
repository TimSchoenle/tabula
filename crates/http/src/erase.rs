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
/// so 0 means the list came back empty: nothing is left to delete.
///
/// # Errors
/// The client's error, a permanent one for an item without a string or number id, the first
/// failed delete's error, or a transient one when the page listed records but every delete
/// answered 404 or 410. That listing lags the deletes; reporting 0 would end the erasure with
/// records further on still in place, so the task is retried instead, within its attempts.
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
    let listed = items_at(&response, items)?;
    let count = listed.len();
    let mut deleted = 0;
    for item in listed {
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
    if deleted == 0 && count > 0 {
        return Err(SectionError::transient(format!(
            "{}: listed {count} records, all already gone; the listing lags the deletes",
            response.endpoint()
        )));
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
        replay_safe: bool,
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
    /// list at `items` must be empty. A page whose deletes all answer 404 or 410 fails the
    /// attempt as transient (see [`delete_page`]), so a processor whose list lags its deletes
    /// is asked again within the task's attempts.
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

    /// An asynchronous erasure job.
    ///
    /// `erase` starts it with `start` under the idempotency key, then sends `poll` and reads it
    /// with `state`. While the job runs, the erase task is deferred (by the response's
    /// `Retry-After`, else `interval`, spending no attempt) and starts again later, so erasers
    /// that declare this section in [`SectionEraser::after`] wait for the processor to finish.
    /// Each deferral sends `start` again under the same key, so the processor must keep the key
    /// for at least as long as its jobs run. `verify_erased` polls once more. Nothing is stored
    /// locally, so `poll` must find the job from the subject or the key alone.
    ///
    /// A replayed start must not begin a second job, so `erase` refuses to run without a
    /// configured [`ApiSettings::idempotency_header`](crate::ApiSettings::idempotency_header),
    /// unless [`EraseShape::replay_safe_start`] says the processor deduplicates starts itself.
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
                replay_safe: false,
            },
        }
    }

    /// Declares that the job shape's `start` request is safe to replay without an idempotency
    /// header, because the processor deduplicates it another way (a deterministic key in the
    /// body, one job per subject). Other shapes ignore it.
    #[must_use]
    pub const fn replay_safe_start(mut self) -> Self {
        if let Kind::Job { replay_safe, .. } = &mut self.kind {
            *replay_safe = true;
        }
        self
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
            Kind::Job {
                start,
                poll,
                state,
                interval,
                replay_safe,
            } => {
                if client.idempotency_header().is_none() && !replay_safe {
                    return Err(SectionError::permanent(format!(
                        "{}: an erasure job needs an idempotency header, or a start the \
                         processor deduplicates (EraseShape::replay_safe_start)",
                        client.section()
                    )));
                }
                start_job(client, cx, start(client, cx)?).await?;
                // Pending defers this task, so dependent erasers start only once the job is done.
                poll_job(client, poll(client, cx)?, state, *interval).await?;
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
