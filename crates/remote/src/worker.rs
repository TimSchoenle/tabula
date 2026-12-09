//! The worker loop: register the sections, claim their tasks, run them, settle.

use std::collections::BTreeMap;
use std::future::Future;
use std::num::NonZeroU32;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use secrecy::ExposeSecret;
use tabula_core::{
    EraseContext, ExtractContext, Partition, PlanContext, RowSink, Section, SectionEraser,
    SectionError,
};
use tabula_proto::task::v1 as pb;
use time::OffsetDateTime;
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tokio_util::task::AbortOnDropHandle;

use crate::client::{TaskClient, retryable};
use crate::convert::{
    self, TaskContext, Unrepresentable, context, failure, pb_partition, status_error,
};

/// One section a service serves, with the version it registers under. Raise the version with
/// every change to how the section is exported or erased.
#[derive(Clone)]
pub struct RemoteSection {
    section: Arc<dyn Section>,
    eraser: Option<Arc<dyn SectionEraser>>,
    version: u32,
    row_schema: Option<String>,
}

impl std::fmt::Debug for RemoteSection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteSection")
            .field("name", &self.section.name())
            .field("version", &self.version)
            .field("erasable", &self.eraser.is_some())
            .finish_non_exhaustive()
    }
}

impl RemoteSection {
    /// `section`, exported only, at `version`.
    pub fn new(section: Arc<dyn Section>, version: u32) -> Self {
        Self {
            section,
            eraser: None,
            version,
            row_schema: None,
        }
    }

    /// Erases the section with `eraser`, whose name must be the section's.
    #[must_use]
    pub fn with_eraser(mut self, eraser: Arc<dyn SectionEraser>) -> Self {
        self.eraser = Some(eraser);
        self
    }

    /// Registers a JSON Schema for the section's rows, for the export's index.
    #[must_use]
    pub fn with_row_schema(mut self, schema: impl Into<String>) -> Self {
        self.row_schema = Some(schema.into());
        self
    }
}

/// How a [`RemoteWorker`] claims and uploads.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct RemoteWorkerConfig {
    /// Tasks run at once.
    pub concurrency: NonZeroU32,
    /// Longest a claim waits for work; the server caps it (20 s by default).
    pub wait: Duration,
    /// Most rows sent in one batch; the server refuses more than 1000.
    pub batch_rows: usize,
    /// Most bytes of rows sent in one batch, kept under the server's message limit.
    pub batch_bytes: usize,
    /// Longest wait between retries of a failed claim or registration.
    pub retry_max: Duration,
    /// Longest one `Complete`, `Fail` or `Release` call may take before it counts as failed
    /// and is retried; a settlement makes at most 4 calls.
    pub settle_timeout: Duration,
    /// Sent with each registration, for the server's logs.
    pub sdk: String,
}

impl Default for RemoteWorkerConfig {
    /// 4 tasks at once, 20 s claims, batches of up to 1000 rows and 4 MiB, retries up to 30 s
    /// apart, settle calls of up to 30 s.
    fn default() -> Self {
        Self {
            concurrency: NonZeroU32::new(4).unwrap_or(NonZeroU32::MIN),
            wait: Duration::from_secs(20),
            batch_rows: 1000,
            batch_bytes: 4 << 20,
            retry_max: Duration::from_secs(30),
            settle_timeout: Duration::from_secs(30),
            sdk: concat!("tabula-remote/", env!("CARGO_PKG_VERSION")).to_owned(),
        }
    }
}

/// Why a [`RemoteWorker`] could not be built or stopped serving.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum RemoteError {
    /// Two sections share a name.
    #[error("section {0} is listed twice")]
    Duplicate(String),
    /// An eraser was given for another section.
    #[error("the eraser of {eraser} was given to section {section}")]
    EraserMismatch {
        /// The section it was given to.
        section: String,
        /// The section it erases.
        eraser: String,
    },
    /// The worker serves no section.
    #[error("no section to serve")]
    Empty,
    /// The batch limits cannot hold a row.
    #[error("batch_rows and batch_bytes must be positive")]
    Batches,
    /// A section's policy has no protocol form.
    #[error(transparent)]
    Unrepresentable(#[from] Unrepresentable),
    /// The server refused a registration: another owner, a lower version, a policy change at
    /// the same version, or a section outside the credential's scope.
    #[error("tabula-server refused section {section}: {status}")]
    Refused {
        /// The section.
        section: String,
        /// The server's answer.
        status: tonic::Status,
    },
}

struct Shared {
    client: TaskClient,
    sections: BTreeMap<String, RemoteSection>,
    config: RemoteWorkerConfig,
}

/// Serves sections for tabula-server: registers them, then claims their tasks and runs them
/// under the server's leases, as an embedded worker would.
///
/// Each task's lease is extended at a third of its length; when the server answers that it
/// was lost or the job cancelled, the task's cancellation token fires and its work is dropped.
/// On shutdown, running tasks are released back to the queue without spending an attempt.
pub struct RemoteWorker {
    shared: Arc<Shared>,
}

impl std::fmt::Debug for RemoteWorker {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RemoteWorker")
            .field("sections", &self.shared.sections.keys().collect::<Vec<_>>())
            .field("config", &self.shared.config)
            .finish_non_exhaustive()
    }
}

impl RemoteWorker {
    /// A worker serving `sections` through `client`.
    ///
    /// # Errors
    /// [`RemoteError`] for no section, a name listed twice, an eraser of another section, a
    /// policy the protocol cannot carry, or zero batch limits.
    pub fn new(
        client: TaskClient,
        sections: impl IntoIterator<Item = RemoteSection>,
        config: RemoteWorkerConfig,
    ) -> Result<Self, RemoteError> {
        if config.batch_rows == 0 || config.batch_bytes == 0 {
            return Err(RemoteError::Batches);
        }
        let mut by_name = BTreeMap::new();
        for section in sections {
            let name = section.section.name().to_owned();
            if let Some(eraser) = &section.eraser
                && eraser.name() != name
            {
                return Err(RemoteError::EraserMismatch {
                    section: name,
                    eraser: eraser.name().to_owned(),
                });
            }
            convert::registration(
                section.section.as_ref(),
                section.eraser.as_deref(),
                section.version,
                section.row_schema.as_deref(),
            )?;
            if by_name.insert(name.clone(), section).is_some() {
                return Err(RemoteError::Duplicate(name));
            }
        }
        if by_name.is_empty() {
            return Err(RemoteError::Empty);
        }
        Ok(Self {
            shared: Arc::new(Shared {
                client,
                sections: by_name,
                config,
            }),
        })
    }

    /// Registers every section, then serves their tasks until `shutdown` fires. A server that
    /// cannot be reached is retried with backoff; a refused registration ends the run.
    ///
    /// # Errors
    /// [`RemoteError::Refused`] when the server refuses a registration.
    pub async fn run(self, shutdown: CancellationToken) -> Result<(), RemoteError> {
        let Some(classes) = self.register(&shutdown).await? else {
            return Ok(());
        };
        let shared = self.shared;
        let concurrency = shared.config.concurrency.get() as usize;
        let mut running = JoinSet::new();
        let mut backoff = Backoff::new(shared.config.retry_max);
        while !shutdown.is_cancelled() {
            while running.try_join_next().is_some() {}
            if running.len() >= concurrency {
                tokio::select! {
                    () = shutdown.cancelled() => break,
                    _ = running.join_next() => continue,
                }
            }
            let free = u32::try_from(concurrency - running.len()).unwrap_or(u32::MAX);
            let claim = shared.client.claim(pb::ClaimRequest {
                classes: classes.clone(),
                max: free,
                wait: Some(convert::duration(shared.config.wait)),
            });
            let claimed = tokio::select! {
                () = shutdown.cancelled() => break,
                claimed = claim => claimed,
            };
            match claimed {
                Ok(response) => {
                    backoff.reset();
                    for task in response.tasks {
                        let shared = Arc::clone(&shared);
                        let stop = shutdown.clone();
                        running.spawn(traced(shared.client.task_traces(), async move {
                            handle(&shared, task, stop).await;
                        }));
                    }
                }
                Err(status) => {
                    tracing::warn!(%status, "tabula-remote could not claim");
                    if !sleep_or_stop(backoff.next(), &shutdown).await {
                        break;
                    }
                }
            }
        }
        // Running tasks see the same token and release themselves.
        while running.join_next().await.is_some() {}
        Ok(())
    }

    /// The classes to claim, or `None` when `shutdown` fired first.
    async fn register(
        &self,
        shutdown: &CancellationToken,
    ) -> Result<Option<Vec<String>>, RemoteError> {
        let protocol = tabula_proto::task::v1::PROTOCOL;
        let mut classes = Vec::new();
        for (name, section) in &self.shared.sections {
            let registration = convert::registration(
                section.section.as_ref(),
                section.eraser.as_deref(),
                section.version,
                section.row_schema.as_deref(),
            )?;
            let mut backoff = Backoff::new(self.shared.config.retry_max);
            let class = loop {
                let request = pb::RegisterSectionRequest {
                    protocol: Some(protocol),
                    sdk: self.shared.config.sdk.clone(),
                    section: Some(registration.clone()),
                };
                let registered = tokio::select! {
                    () = shutdown.cancelled() => return Ok(None),
                    registered = self.shared.client.register(request) => registered,
                };
                match registered {
                    Ok(response) => break response.task_class,
                    Err(status) if retryable(&status) => {
                        tracing::warn!(section = %name, %status, "tabula-remote retries a registration");
                        if !sleep_or_stop(backoff.next(), shutdown).await {
                            return Ok(None);
                        }
                    }
                    Err(status) => {
                        return Err(RemoteError::Refused {
                            section: name.clone(),
                            status,
                        });
                    }
                }
            };
            tracing::info!(section = %name, %class, version = section.version, "tabula-remote registered a section");
            classes.push(class);
        }
        Ok(Some(classes))
    }
}

/// Exponential backoff from 250 ms to `max`.
struct Backoff {
    next: Duration,
    max: Duration,
}

impl Backoff {
    const FIRST: Duration = Duration::from_millis(250);

    const fn new(max: Duration) -> Self {
        Self {
            next: Self::FIRST,
            max,
        }
    }

    fn next(&mut self) -> Duration {
        let now = self.next.min(self.max);
        self.next = now.saturating_mul(2);
        now
    }

    const fn reset(&mut self) {
        self.next = Self::FIRST;
    }
}

/// Sleeps for `wait`; `false` when `shutdown` fired first.
async fn sleep_or_stop(wait: Duration, shutdown: &CancellationToken) -> bool {
    tokio::select! {
        () = shutdown.cancelled() => false,
        () = tokio::time::sleep(wait) => true,
    }
}

/// What a task's work produced.
enum Done {
    Plan(Vec<Partition>),
    Extract(u64),
    Settled,
}

/// Why a task's work stopped before it settled.
enum Stopped {
    /// The server took the task back; nothing to settle.
    LeaseGone,
    /// The worker is shutting down; the task is released.
    Shutdown,
}

/// Runs a task's work in a fresh trace, inside a `tabula.task` span naming the trace, so its
/// log lines and the server's for its calls share a trace id. With a caller's trace source
/// (`fresh` false) the calls carry that source's context instead, so no trace is started here:
/// a span naming it would point at a trace the server never sees.
async fn traced<F: std::future::Future<Output = ()>>(fresh: bool, work: F) {
    use tracing::Instrument as _;
    match fresh.then(crate::trace::fresh).flatten() {
        Some(parent) => {
            let span = tracing::info_span!("tabula.task", trace_id = %parent.trace_id_hex());
            crate::trace::scope(parent, work.instrument(span)).await;
        }
        None => work.await,
    }
}

async fn handle(shared: &Shared, task: pb::Task, shutdown: CancellationToken) {
    let lease_gone = CancellationToken::new();
    let beat = heartbeat(shared.client.clone(), task.clone(), lease_gone.clone());
    // The heartbeat runs as its own task, so it takes the trace context and the task's span
    // along. Both guards
    // act when this handler is dropped too (the worker dropped, a section panicked): a
    // heartbeat left running would keep extending a lease nobody works on.
    let beat = tracing::Instrument::in_current_span(beat);
    let heartbeats = AbortOnDropHandle::new(match crate::trace::current() {
        Some(parent) => tokio::spawn(crate::trace::scope(parent, beat)),
        None => tokio::spawn(beat),
    });
    let cancel = CancellationToken::new();
    let _cancel_on_drop = cancel.clone().drop_guard();
    let outcome = tokio::select! {
        result = work(shared, &task, cancel.clone()) => Ok(result),
        () = lease_gone.cancelled() => Err(Stopped::LeaseGone),
        () = shutdown.cancelled() => Err(Stopped::Shutdown),
    };
    cancel.cancel();
    heartbeats.abort();
    match outcome {
        Ok(Ok(done)) => settle_done(shared, &task, done).await,
        Ok(Err(error)) => {
            let request = failure(&task, &error);
            let client = shared.client.clone();
            report(shared, &task, "fail", || {
                let (client, request) = (client.clone(), request.clone());
                async move { client.fail(request).await.map(|r| r.outcome()) }
            })
            .await;
        }
        Err(Stopped::LeaseGone) => {
            tracing::info!(task = %task.task_id, "tabula-remote dropped a task: lease lost or job cancelled");
        }
        Err(Stopped::Shutdown) => {
            let request = pb::ReleaseRequest {
                task_id: task.task_id.clone(),
                lease_token: task.lease_token.clone(),
            };
            let client = shared.client.clone();
            report(shared, &task, "release", || {
                let (client, request) = (client.clone(), request.clone());
                async move { client.release(request).await.map(|r| r.outcome()) }
            })
            .await;
        }
    }
}

async fn settle_done(shared: &Shared, task: &pb::Task, done: Done) {
    let mut request = pb::CompleteRequest {
        task_id: task.task_id.clone(),
        lease_token: task.lease_token.clone(),
        ..pb::CompleteRequest::default()
    };
    match done {
        Done::Plan(partitions) => {
            request.partitions = partitions.iter().map(pb_partition).collect();
        }
        Done::Extract(rows) => request.rows = rows,
        Done::Settled => {}
    }
    let client = shared.client.clone();
    report(shared, task, "complete", || {
        let (client, request) = (client.clone(), request.clone());
        async move { client.complete(request).await.map(|r| r.outcome()) }
    })
    .await;
}

/// Makes a settle call, retrying what may pass on retry a few times. Each call is bounded by
/// `settle_timeout`, so a settlement ends within about 4 of them plus 2 s of backoff.
async fn report<F, Fut>(shared: &Shared, task: &pb::Task, what: &str, call: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = Result<pb::SettleOutcome, tonic::Status>>,
{
    const ATTEMPTS: u32 = 4;
    let mut backoff = Backoff::new(Duration::from_secs(5));
    for attempt in 1..=ATTEMPTS {
        let outcome = tokio::time::timeout(shared.config.settle_timeout, call())
            .await
            .unwrap_or_else(|_| {
                Err(tonic::Status::deadline_exceeded(
                    "the settle call took longer than settle_timeout",
                ))
            });
        match outcome {
            Ok(pb::SettleOutcome::LeaseLost) => {
                tracing::info!(task = %task.task_id, what, "tabula-remote settled too late: the lease was lost");
                return;
            }
            Ok(_) => return,
            Err(status) if retryable(&status) && attempt < ATTEMPTS => {
                tokio::time::sleep(backoff.next()).await;
            }
            Err(status) => {
                // The lease runs out and the task is retried; nothing else to do here.
                tracing::warn!(task = %task.task_id, what, %status, "tabula-remote could not settle a task");
                return;
            }
        }
    }
}

/// Extends the lease at a third of what is left of it, until the server says it is gone.
async fn heartbeat(client: TaskClient, task: pb::Task, gone: CancellationToken) {
    let mut expires = convert::timestamp(task.lease_expires_at.as_ref());
    loop {
        let left = expires.map_or(Duration::from_secs(10), |at| {
            Duration::try_from(at - OffsetDateTime::now_utc()).unwrap_or(Duration::ZERO)
        });
        tokio::time::sleep((left / 3).max(Duration::from_secs(1))).await;
        // A heartbeat still pending when the lease runs out cannot save it: the server may
        // hand the task to another worker, so stop working on it here.
        let until_expiry = expires.map_or(Duration::from_secs(10), |at| {
            Duration::try_from(at - OffsetDateTime::now_utc()).unwrap_or(Duration::ZERO)
        });
        let request = pb::HeartbeatRequest {
            task_id: task.task_id.clone(),
            lease_token: task.lease_token.clone(),
        };
        let Ok(answer) = tokio::time::timeout(until_expiry, client.heartbeat(request)).await else {
            tracing::warn!(task = %task.task_id, "tabula-remote gave up a task: no heartbeat answer before the lease ran out");
            gone.cancel();
            return;
        };
        match answer {
            Ok(response) if response.outcome() == pb::HeartbeatOutcome::Extended => {
                expires = convert::timestamp(response.lease_expires_at.as_ref()).or(expires);
            }
            Ok(_) => {
                gone.cancel();
                return;
            }
            Err(status) => {
                // Keep trying until the lease would have run out: a server restart is brief.
                tracing::warn!(task = %task.task_id, %status, "tabula-remote missed a heartbeat");
                if expires.is_some_and(|at| at <= OffsetDateTime::now_utc()) {
                    gone.cancel();
                    return;
                }
            }
        }
    }
}

/// Runs `call` under the section's timeout.
async fn timed<T>(
    limit: Option<Duration>,
    call: impl Future<Output = Result<T, SectionError>>,
) -> Result<T, SectionError> {
    match limit {
        None => call.await,
        Some(limit) => tokio::time::timeout(limit, call).await.unwrap_or_else(|_| {
            Err(SectionError::transient(format!(
                "timed out after {limit:?}"
            )))
        }),
    }
}

async fn work(
    shared: &Shared,
    task: &pb::Task,
    cancel: CancellationToken,
) -> Result<Done, SectionError> {
    let entry = shared.sections.get(&task.section).ok_or_else(|| {
        SectionError::permanent(format!(
            "this service does not serve section {}",
            task.section
        ))
    })?;
    let section = entry.section.as_ref();
    let limit = section.timeout();
    let cx = context(task)?;
    match task.phase() {
        pb::Phase::Plan => {
            let plan = PlanContext::new(&cx.subject, cx.as_of, cx.job, cancel)
                .with_identifier(cx.identifier.as_ref().map(ExposeSecret::expose_secret));
            Ok(Done::Plan(timed(limit, section.plan(&plan)).await?))
        }
        pb::Phase::Extract => {
            let extract = ExtractContext::new(
                &cx.subject,
                &cx.partition,
                cx.as_of,
                cx.job,
                cx.attempt,
                cancel,
            )
            .with_identifier(cx.identifier.as_ref().map(ExposeSecret::expose_secret));
            let mut sink = Batches::new(&shared.client, task, &shared.config);
            timed(limit, section.extract(&extract, &mut sink)).await?;
            sink.flush().await?;
            Ok(Done::Extract(sink.total))
        }
        pb::Phase::Erase => {
            let eraser = eraser(entry)?;
            erase(&shared.client, task, eraser, &cx, limit, cancel).await?;
            Ok(Done::Settled)
        }
        pb::Phase::Verify => {
            let eraser = eraser(entry)?;
            let verify = erase_context(&cx, cancel);
            if timed(limit, eraser.verify_erased(&verify)).await? {
                Ok(Done::Settled)
            } else {
                Err(SectionError::transient(
                    "rows of the subject remain after erasure",
                ))
            }
        }
        pb::Phase::Unspecified => Err(SectionError::permanent(
            "the server sent a task without a phase",
        )),
    }
}

fn eraser(entry: &RemoteSection) -> Result<&dyn SectionEraser, SectionError> {
    entry.eraser.as_deref().ok_or_else(|| {
        SectionError::permanent(format!(
            "section {} has no eraser in this service",
            entry.section.name()
        ))
    })
}

fn erase_context(cx: &TaskContext, cancel: CancellationToken) -> EraseContext<'_> {
    EraseContext::new(&cx.subject, cx.as_of, cx.job, cx.attempt, cancel)
        .with_identifier(cx.identifier.as_ref().map(ExposeSecret::expose_secret))
}

/// Erases batches until one removes nothing, reporting each.
async fn erase(
    client: &TaskClient,
    task: &pb::Task,
    eraser: &dyn SectionEraser,
    cx: &TaskContext,
    limit: Option<Duration>,
    cancel: CancellationToken,
) -> Result<(), SectionError> {
    let erase = erase_context(cx, cancel);
    for batch in 0u64.. {
        let removed = timed(limit, eraser.erase(&erase, &cx.partition)).await?;
        client
            .report_erase(pb::ReportEraseRequest {
                task_id: task.task_id.clone(),
                lease_token: task.lease_token.clone(),
                idempotency_key: format!("{}:{}:{batch}", task.task_id, cx.attempt),
                erased: removed,
            })
            .await
            .map_err(status_error)?;
        if removed == 0 {
            break;
        }
    }
    Ok(())
}

/// Collects rows into batches and sends each with the next `seq`.
struct Batches<'a> {
    client: &'a TaskClient,
    task: &'a pb::Task,
    config: &'a RemoteWorkerConfig,
    seq: u64,
    rows: Vec<String>,
    bytes: usize,
    total: u64,
}

impl<'a> Batches<'a> {
    fn new(client: &'a TaskClient, task: &'a pb::Task, config: &'a RemoteWorkerConfig) -> Self {
        Self {
            client,
            task,
            config,
            seq: 0,
            rows: Vec::new(),
            bytes: 0,
            total: 0,
        }
    }

    /// Sends the pending rows, if any. A replayed batch is ignored by the server, so a lost
    /// answer is retried with the same `seq`.
    async fn flush(&mut self) -> Result<(), SectionError> {
        if self.rows.is_empty() {
            return Ok(());
        }
        let request = pb::AppendRowsRequest {
            task_id: self.task.task_id.clone(),
            lease_token: self.task.lease_token.clone(),
            seq: self.seq,
            rows: std::mem::take(&mut self.rows),
        };
        let count = request.rows.len() as u64;
        let mut backoff = Backoff::new(Duration::from_secs(5));
        let mut attempt = 0;
        loop {
            attempt += 1;
            match self.client.append_rows(request.clone()).await {
                Ok(_) => break,
                Err(status) if retryable(&status) && attempt < 4 => {
                    tokio::time::sleep(backoff.next()).await;
                }
                Err(status) => return Err(status_error(status)),
            }
        }
        self.seq += 1;
        self.total += count;
        self.bytes = 0;
        Ok(())
    }
}

#[async_trait]
impl RowSink for Batches<'_> {
    async fn push(&mut self, row: serde_json::Value) -> Result<(), SectionError> {
        if !row.is_object() {
            return Err(SectionError::permanent("a row must be a JSON object"));
        }
        let text = row.to_string();
        if !self.rows.is_empty()
            && (self.rows.len() >= self.config.batch_rows
                || self.bytes + text.len() > self.config.batch_bytes)
        {
            self.flush().await?;
        }
        self.bytes += text.len();
        self.rows.push(text);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backoff_doubles_up_to_its_cap() {
        let mut backoff = Backoff::new(Duration::from_secs(1));
        let waits: Vec<_> = (0..4).map(|_| backoff.next()).collect();
        assert_eq!(
            waits,
            [250, 500, 1000, 1000].map(Duration::from_millis).to_vec()
        );
        backoff.reset();
        assert_eq!(backoff.next(), Duration::from_millis(250));
    }
}
