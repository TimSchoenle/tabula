//! [`TaskApi`]: the `tabula.task.v1.TaskService` implementation over the engine's stores.

use std::collections::BTreeMap;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use futures::Stream;
use tabula_archive::PartKey;
use tabula_core::{
    BlobClass, BlobError, BlobKey, CatalogEntry, ClaimedTask, Clock, Completion, FailureKind,
    Heartbeat, KeyProvider, NewTask, PlaceRequest, Protocol, REMOTE_CLASS_PREFIX, Registration,
    RestrictionCursor, RestrictionFeed, SectionCatalog, Settle, StoreError, TaskClass, TaskId,
    TaskPhase, TenantId, WorkerId, WorkerProfile,
};
use tabula_core::{BlobStores, JobStore};
use tabula_proto::task::v1 as pb;
use tabula_proto::task::v1::task_service_server::TaskService;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tonic::{Request, Response, Status};

use crate::auth::{AuthError, Authenticator, Principal, Scope, Scopes, bearer};
use crate::convert;
use crate::grant::{Grant, GrantKey};
use crate::upload::{self, Target, UploadError, UploadLimits};

/// Tuning for [`TaskApi`].
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct TaskApiConfig {
    /// The lease a claim and each heartbeat grant.
    pub lease: Duration,
    /// The longest a claim waits for work, below the idle timeouts of proxies on the way.
    pub max_wait: Duration,
    /// Most tasks one claim hands out.
    pub max_claim: u32,
    /// How often a waiting claim looks for work, besides the store's wake-ups.
    pub poll: Duration,
    /// Most partitions one plan may report.
    pub max_partitions: usize,
    /// Longest stored failure message, in bytes.
    pub max_message: usize,
    /// What one extract may send.
    pub upload: UploadLimits,
    /// How often the restriction stream looks for changes.
    pub restriction_poll: Duration,
}

impl Default for TaskApiConfig {
    /// A 60 s lease, claims waiting up to 20 s for up to 16 tasks, polling every second; 10 000
    /// partitions a plan; 512-byte messages; restrictions polled every 2 s.
    fn default() -> Self {
        Self {
            lease: Duration::from_mins(1),
            max_wait: Duration::from_secs(20),
            max_claim: 16,
            poll: Duration::from_secs(1),
            max_partitions: 10_000,
            max_message: 512,
            upload: UploadLimits::default(),
            restriction_poll: Duration::from_secs(2),
        }
    }
}

/// What [`TaskApi`] works with.
pub struct TaskApiParts {
    /// The queue.
    pub jobs: Arc<dyn JobStore>,
    /// The registered sections.
    pub catalog: Arc<dyn SectionCatalog>,
    /// The restriction change feed.
    pub restrictions: Arc<dyn RestrictionFeed>,
    /// Where parts go.
    pub blobs: BlobStores,
    /// Unwraps each export's part key, to seal the rows remote workers send.
    pub keys: Arc<dyn KeyProvider>,
    /// Verifies callers.
    pub auth: Arc<dyn Authenticator>,
    /// What each caller may do.
    pub scopes: Scopes,
    /// Seals lease tokens; the same on every replica.
    pub grants: GrantKey,
    /// The time.
    pub clock: Arc<dyn Clock>,
}

/// The task API: remote workers register their sections, claim their tasks, stream rows and
/// settle, under the same leases, retries and deferrals as embedded workers.
///
/// Every call is authenticated ([`Authenticator`]) and checked against the caller's [`Scope`]:
/// a caller registers and claims only its own sections, settles only tasks it was handed (the
/// lease token is sealed to it), and never sees another section's identifiers. Failure messages
/// are capped and scrubbed of the task's identifiers before they are stored.
pub struct TaskApi {
    parts: TaskApiParts,
    config: TaskApiConfig,
    protocol: Protocol,
    shutdown: CancellationToken,
}

type Watch = Pin<Box<dyn Stream<Item = Result<pb::WatchRestrictionsResponse, Status>> + Send>>;

impl TaskApi {
    /// The API over `parts`, speaking `tabula_proto`'s protocol version.
    ///
    /// # Errors
    /// A message when a section is in two principals' scopes or the config is unusable.
    pub fn new(parts: TaskApiParts, config: TaskApiConfig) -> Result<Self, String> {
        parts.scopes.validate()?;
        if config.lease < Duration::from_secs(3) {
            return Err("the lease must be at least 3 s".to_owned());
        }
        if config.max_claim == 0 || config.max_partitions == 0 {
            return Err("max_claim and max_partitions must be positive".to_owned());
        }
        let p = pb::PROTOCOL;
        Ok(Self {
            parts,
            config,
            protocol: Protocol::new(p.major, p.minor),
            shutdown: CancellationToken::new(),
        })
    }

    /// Ends every open `WatchRestrictions` stream with `UNAVAILABLE` once `shutdown` is
    /// cancelled, so a graceful shutdown, which waits for open streams, can finish; the worker
    /// reconnects to another replica from its cursor. Without it the streams run until their
    /// callers close them.
    #[must_use]
    pub fn with_shutdown(mut self, shutdown: CancellationToken) -> Self {
        self.shutdown = shutdown;
        self
    }

    async fn caller<T>(&self, request: &Request<T>) -> Result<(Principal, &Scope), Status> {
        let token = bearer(request.metadata()).map_err(unauthenticated)?;
        let principal = self
            .parts
            .auth
            .authenticate(token)
            .await
            .map_err(unauthenticated)?;
        let scope = self.parts.scopes.get(&principal).ok_or_else(|| {
            tracing::warn!(%principal, "tabula refused a caller without a scope");
            Status::permission_denied("no scope for this caller")
        })?;
        Ok((principal, scope))
    }

    /// Opens `token` for `principal` and checks it is the lease of `task_id`, so a worker
    /// holding several tasks' tokens cannot settle one task with another's.
    fn grant(&self, task_id: &str, token: &str, principal: &Principal) -> Result<Grant, Status> {
        let grant = self
            .parts
            .grants
            .open(token, principal)
            .ok_or_else(|| Status::invalid_argument("the lease token is not valid"))?;
        if task_id != grant.task().to_string() {
            return Err(Status::invalid_argument(
                "the task id does not match the lease token",
            ));
        }
        Ok(grant)
    }

    /// Extends the grant's lease, refusing when it is gone: rows are only accepted from the
    /// current claim. A batch put after a lease is lost in between lands under the old claim's
    /// key, which nothing joins.
    async fn fence(&self, grant: &Grant) -> Result<Heartbeat, Status> {
        self.parts
            .jobs
            .heartbeat(grant.task(), grant.lease(), self.config.lease, self.now())
            .await
            .map_err(store_status)
    }

    fn now(&self) -> time::OffsetDateTime {
        self.parts.clock.now()
    }

    /// The key the grant's rows are sealed with. Remote extracts are always sealed: an export
    /// without a part key is refused at claim time, so a missing one here is an error.
    fn sealing(&self, grant: &Grant) -> Result<Arc<PartKey>, Status> {
        let wrapped = grant
            .part_key()
            .map_err(Status::internal)?
            .ok_or_else(|| Status::failed_precondition("the export has no part key"))?;
        PartKey::unwrap(self.parts.keys.as_ref(), grant.job(), &wrapped)
            .map(Arc::new)
            .map_err(|err| {
                tracing::error!(job = %grant.job(), error = %err, "tabula cannot unwrap a part key");
                Status::unavailable("the part key cannot be unwrapped")
            })
    }

    fn target(&self, grant: &Grant) -> Result<Target<'_>, Status> {
        let store = grant
            .store
            .clone()
            .ok_or_else(|| Status::failed_precondition("the task writes no part"))?;
        Ok(Target {
            blobs: &self.parts.blobs,
            store,
            sealing: self.sealing(grant)?,
        })
    }

    /// Turns a claimed task into the message the worker gets, or settles it here when it cannot
    /// run remotely; `None` then.
    ///
    /// `claimed_at` is the time the claim was made with, which the store's lease runs from.
    async fn hand_out(
        &self,
        task: ClaimedTask,
        principal: &Principal,
        sections: &BTreeMap<String, CatalogEntry>,
        claimed_at: time::OffsetDateTime,
    ) -> Result<Option<pb::Task>, Status> {
        let now = self.now();
        let entry = task.section.as_deref().and_then(|s| sections.get(s));
        let (Some(phase), Some(entry), Some(subject)) =
            (convert::phase(task.phase), entry, task.subject.as_ref())
        else {
            // A remote class should only hold section tasks with a subject; anything else is
            // the engine's and goes back.
            tracing::error!(task = %task.id, phase = task.phase.as_str(), "tabula handed back a task no remote worker runs");
            self.parts
                .jobs
                .release(task.id, task.lease, now)
                .await
                .map_err(store_status)?;
            return Ok(None);
        };
        let identifier = entry
            .spec
            .namespace
            .as_ref()
            .and_then(|ns| task.identifiers.get(ns))
            .map(str::to_owned);
        if task.phase == TaskPhase::Extract && task.part_key.is_none() {
            // Exports have had part keys since sealed parts; rows of one without are never
            // written in plaintext.
            tracing::error!(task = %task.id, job = %task.job_id, "tabula refused a remote extract without a part key");
            self.parts
                .jobs
                .fail(
                    task.id,
                    task.lease,
                    FailureKind::Permanent,
                    "the export has no part key",
                    None,
                    now,
                )
                .await
                .map_err(store_status)?;
            return Ok(None);
        }
        let store = if task.phase == TaskPhase::Extract {
            let request =
                PlaceRequest::new(BlobClass::Part, task.job_id).with_region(task.region.as_ref());
            match self.parts.blobs.place(&request) {
                Ok((store, _)) => Some(store),
                Err(err) => {
                    let kind = if matches!(err, BlobError::Unplaceable(_)) {
                        FailureKind::Permanent
                    } else {
                        FailureKind::Transient
                    };
                    self.parts
                        .jobs
                        .fail(task.id, task.lease, kind, &err.to_string(), None, now)
                        .await
                        .map_err(store_status)?;
                    return Ok(None);
                }
            }
        } else {
            None
        };
        let grant = Grant::from_claim(&task, subject, &entry.spec.name, identifier.clone(), store);
        let lease_token = self
            .parts
            .grants
            .seal(&grant, principal)
            .map_err(Status::internal)?;
        Ok(Some(pb::Task {
            task_id: task.id.to_string(),
            lease_token,
            lease_expires_at: Some(convert::timestamp(claimed_at + self.config.lease)),
            phase: phase.into(),
            job_id: task.job_id.to_string(),
            job_kind: match task.kind {
                tabula_core::JobKind::Export => pb::JobKind::Export,
                tabula_core::JobKind::Erase => pb::JobKind::Erase,
            }
            .into(),
            section: entry.spec.name.clone(),
            partition: task.partition.as_ref().map(convert::partition),
            seq: task.seq,
            attempt: task.attempts,
            as_of: Some(convert::timestamp(task.as_of)),
            tenant: subject.tenant().as_str().to_owned(),
            subject_id: subject.id().to_owned(),
            identifier,
        }))
    }

    /// The classes a claim asks for, each one of the caller's registered sections; marks them
    /// seen.
    async fn claim_classes(
        &self,
        classes: &[String],
        principal: &Principal,
        scope: &Scope,
    ) -> Result<(Vec<TaskClass>, BTreeMap<String, CatalogEntry>), Status> {
        if classes.is_empty() {
            return Err(Status::invalid_argument("name at least one class"));
        }
        let now = self.now();
        let mut names = Vec::with_capacity(classes.len());
        let mut parsed = Vec::with_capacity(classes.len());
        for class in classes {
            let name = class
                .strip_prefix(REMOTE_CLASS_PREFIX)
                .filter(|name| scope.covers(name))
                .ok_or_else(|| Status::permission_denied(format!("class {class} is not yours")))?;
            let class = TaskClass::new(class.clone())
                .map_err(|e| Status::invalid_argument(e.to_string()))?;
            if !self
                .parts
                .catalog
                .seen(name, principal.as_str(), now)
                .await
                .map_err(store_status)?
            {
                return Err(Status::failed_precondition(format!(
                    "register section {name} first"
                )));
            }
            names.push(name.to_owned());
            parsed.push(class);
        }
        let sections = self
            .parts
            .catalog
            .sections()
            .await
            .map_err(store_status)?
            .into_iter()
            .filter(|e| names.contains(&e.spec.name))
            .map(|e| (e.spec.name.clone(), e))
            .collect();
        Ok((parsed, sections))
    }

    /// The completion to settle with, and for an extract the batches its part was joined from,
    /// to delete once the settle is written.
    async fn complete_task(
        &self,
        grant: &Grant,
        request: &pb::CompleteRequest,
    ) -> Result<(Completion, Vec<BlobKey>), Status> {
        match grant.phase {
            TaskPhase::SectionPlan => {
                if request.partitions.len() > self.config.max_partitions {
                    return Err(Status::invalid_argument(format!(
                        "a plan reports at most {} partitions",
                        self.config.max_partitions
                    )));
                }
                let class = TaskClass::new(format!("{REMOTE_CLASS_PREFIX}{}", grant.section))
                    .map_err(|e| Status::internal(e.to_string()))?;
                let next = request
                    .partitions
                    .iter()
                    .enumerate()
                    .map(|(seq, p)| {
                        Ok(NewTask {
                            id: TaskId::new(),
                            phase: TaskPhase::Extract,
                            class: class.clone(),
                            section: Some(grant.section.clone()),
                            partition: Some(convert::from_pb_partition(p)?),
                            seq: u32::try_from(seq)
                                .map_err(|_| Status::invalid_argument("too many partitions"))?,
                            level: 0,
                        })
                    })
                    .collect::<Result<_, Status>>()?;
                Ok((
                    Completion {
                        next,
                        ..Completion::default()
                    },
                    Vec::new(),
                ))
            }
            TaskPhase::Extract => {
                let target = self.target(grant)?;
                let (part, chunks) =
                    upload::finish_part(&target, grant, request.rows, &self.config.upload)
                        .await
                        .map_err(|e| upload_status(&e, grant))?;
                Ok((
                    Completion {
                        part: Some(part),
                        ..Completion::default()
                    },
                    chunks,
                ))
            }
            _ => Ok((Completion::default(), Vec::new())),
        }
    }

    fn watch(&self, scope: &Scope, after: Option<RestrictionCursor>) -> Watch {
        // One tenant: let the store filter. Several or all: read every change, drop the rest.
        let only: Option<TenantId> = scope
            .tenants
            .as_ref()
            .filter(|t| t.len() == 1)
            .and_then(|t| t.first().cloned());
        let state = WatchState {
            feed: Arc::clone(&self.parts.restrictions),
            scope: scope.clone(),
            only,
            cursor: after,
            synced: after.is_some(),
            caught_up: false,
            pending: std::collections::VecDeque::new(),
            poll: self.config.restriction_poll,
            shutdown: self.shutdown.clone(),
            ended: false,
        };
        Box::pin(futures::stream::unfold(state, WatchState::next))
    }
}

/// The restriction stream's position.
struct WatchState {
    feed: Arc<dyn RestrictionFeed>,
    scope: Scope,
    only: Option<TenantId>,
    cursor: Option<RestrictionCursor>,
    /// Past the snapshot: lifts are news. A resumed stream starts here.
    synced: bool,
    /// The `synced` marker was sent: the reader holds every change up to the feed's head.
    caught_up: bool,
    pending: std::collections::VecDeque<pb::WatchRestrictionsResponse>,
    poll: Duration,
    shutdown: CancellationToken,
    /// The shutdown status was sent; the stream ends.
    ended: bool,
}

const WATCH_PAGE: u32 = 500;

impl WatchState {
    async fn next(mut self) -> Option<(Result<pb::WatchRestrictionsResponse, Status>, Self)> {
        loop {
            if self.ended {
                return None;
            }
            if self.shutdown.is_cancelled() {
                self.ended = true;
                return Some((
                    Err(Status::unavailable("tabula-server is shutting down")),
                    self,
                ));
            }
            if let Some(message) = self.pending.pop_front() {
                return Some((Ok(message), self));
            }
            let page = match self
                .feed
                .restriction_changes(self.only.as_ref(), self.cursor, WATCH_PAGE)
                .await
            {
                Ok(page) => page,
                Err(err) => return Some((Err(store_status(err)), self)),
            };
            let full = page.changes.len() >= WATCH_PAGE as usize;
            for change in page.changes {
                self.cursor = Some(change.cursor);
                if !self.scope.watches(change.restriction.subject.tenant()) {
                    continue;
                }
                // The snapshot holds the restrictions in force; a lift is news only after it.
                if !self.synced && change.restriction.lifted_at.is_some() {
                    continue;
                }
                self.pending.push_back(pb::WatchRestrictionsResponse {
                    cursor: change.cursor.to_string(),
                    restriction: Some(convert::restriction(&change.restriction)),
                    synced: false,
                });
            }
            // Sent once per stream, a resumed one too: it tells the reader the replay of what
            // it missed is over, so its copy is current again.
            let caught_up = !full && !page.held_back;
            if caught_up && !self.caught_up {
                self.synced = true;
                self.caught_up = true;
                self.pending.push_back(pb::WatchRestrictionsResponse {
                    cursor: self.cursor.map_or_else(String::new, |c| c.to_string()),
                    restriction: None,
                    synced: true,
                });
            }
            if self.pending.is_empty() {
                tokio::select! {
                    () = tokio::time::sleep(self.poll) => {}
                    () = self.shutdown.cancelled() => {}
                }
            }
        }
    }
}

fn unauthenticated(err: AuthError) -> Status {
    match err {
        AuthError::Missing => Status::unauthenticated("a bearer token is required"),
        AuthError::Invalid(reason) => {
            tracing::info!(%reason, "tabula refused a token");
            Status::unauthenticated("the token is not valid")
        }
        AuthError::Unavailable(reason) => {
            tracing::error!(%reason, "tabula cannot check tokens");
            Status::unavailable("tokens cannot be checked now")
        }
    }
}

fn store_status(err: StoreError) -> Status {
    match err {
        StoreError::Backend(reason) => {
            tracing::error!(%reason, "tabula's store failed");
            Status::unavailable("the store is unavailable")
        }
        StoreError::Corrupt(reason) => {
            tracing::error!(%reason, "tabula refused a store request");
            Status::internal("the request could not be stored")
        }
        StoreError::JobNotFound(_) => Status::not_found("no such job"),
        other => Status::failed_precondition(other.to_string()),
    }
}

fn upload_status(err: &UploadError, grant: &Grant) -> Status {
    match err {
        UploadError::Refused(reason) => Status::invalid_argument(reason.clone()),
        UploadError::Gap(..) => Status::failed_precondition(err.to_string()),
        UploadError::Unavailable(reason) => {
            tracing::error!(job = %grant.job(), %reason, "tabula could not store rows");
            Status::unavailable("the rows could not be stored")
        }
    }
}

const fn settle(outcome: Settle) -> pb::SettleOutcome {
    match outcome {
        Settle::Applied => pb::SettleOutcome::Applied,
        Settle::LeaseLost => pb::SettleOutcome::LeaseLost,
    }
}

/// The worker id a principal's claims are leased under.
fn worker(principal: &Principal) -> Result<WorkerId, Status> {
    let mut id = format!("remote:{principal}");
    let mut end = id.len().min(256);
    while !id.is_char_boundary(end) {
        end -= 1;
    }
    id.truncate(end);
    WorkerId::new(id).map_err(|e| Status::internal(e.to_string()))
}

#[tonic::async_trait]
impl TaskService for TaskApi {
    async fn register_section(
        &self,
        request: Request<pb::RegisterSectionRequest>,
    ) -> Result<Response<pb::RegisterSectionResponse>, Status> {
        let (principal, scope) = self.caller(&request).await?;
        let body = request.get_ref();
        let protocol = convert::protocol(body.protocol.as_ref())?;
        if !self.protocol.accepts(protocol) {
            tracing::warn!(%principal, worker = %protocol, server = %self.protocol, "tabula refused a protocol version");
            return Err(Status::failed_precondition(format!(
                "protocol {protocol} is not supported; this server speaks {}",
                self.protocol
            )));
        }
        let spec = convert::spec(body.section.as_ref())?;
        if !scope.covers(&spec.name) {
            return Err(Status::permission_denied(format!(
                "section {} is not yours",
                spec.name
            )));
        }
        let class = spec
            .class()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        let name = spec.name.clone();
        let registration = Registration::new(spec, principal.as_str(), protocol, body.sdk.clone());
        match self
            .parts
            .catalog
            .register(registration, self.now())
            .await
            .map_err(store_status)?
        {
            Ok(entry) => {
                tracing::info!(%principal, section = %name, version = entry.spec.version, "tabula registered a section");
                Ok(Response::new(pb::RegisterSectionResponse {
                    task_class: class.as_str().to_owned(),
                    protocol: Some(convert::to_pb_protocol(self.protocol)),
                }))
            }
            Err(refusal) => Err(Status::failed_precondition(refusal.to_string())),
        }
    }

    async fn claim(
        &self,
        request: Request<pb::ClaimRequest>,
    ) -> Result<Response<pb::ClaimResponse>, Status> {
        let (principal, scope) = self.caller(&request).await?;
        let body = request.get_ref();
        let (classes, sections) = self.claim_classes(&body.classes, &principal, scope).await?;
        let max = body.max.clamp(1, self.config.max_claim);
        let wait = convert::duration(body.wait.as_ref())?
            .unwrap_or_default()
            .min(self.config.max_wait);
        let profile = WorkerProfile {
            classes,
            concurrency: NonZeroU32::new(max).unwrap_or(NonZeroU32::MIN),
            max_task_cost: u64::MAX,
            lease: self.config.lease,
        };
        let worker = worker(&principal)?;
        let deadline = Instant::now() + wait;
        let mut tasks = Vec::new();
        // Tasks handed back (released without spending an attempt) are claimable again at
        // once, so a class holding work no remote worker runs would otherwise spin here.
        let mut handed_back = 0;
        'claiming: loop {
            while tasks.len() < max as usize {
                let claimed_at = self.now();
                let Some(task) = self
                    .parts
                    .jobs
                    .claim(&worker, &profile, claimed_at)
                    .await
                    .map_err(store_status)?
                else {
                    break;
                };
                if let Some(task) = self
                    .hand_out(task, &principal, &sections, claimed_at)
                    .await?
                {
                    tasks.push(task);
                    continue;
                }
                handed_back += 1;
                if handed_back >= max {
                    if tasks.is_empty() {
                        return Err(Status::failed_precondition(
                            "these classes hold tasks no remote worker can run; see the server log",
                        ));
                    }
                    break 'claiming;
                }
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if !tasks.is_empty() || left.is_zero() {
                break;
            }
            self.parts
                .jobs
                .wait_for_work(left.min(self.config.poll))
                .await;
        }
        Ok(Response::new(pb::ClaimResponse { tasks }))
    }

    async fn heartbeat(
        &self,
        request: Request<pb::HeartbeatRequest>,
    ) -> Result<Response<pb::HeartbeatResponse>, Status> {
        let (principal, _) = self.caller(&request).await?;
        let body = request.get_ref();
        let grant = self.grant(&body.task_id, &body.lease_token, &principal)?;
        let now = self.now();
        let outcome = self
            .parts
            .jobs
            .heartbeat(grant.task(), grant.lease(), self.config.lease, now)
            .await
            .map_err(store_status)?;
        let (outcome, expires) = match outcome {
            Heartbeat::Extended => (
                pb::HeartbeatOutcome::Extended,
                Some(convert::timestamp(now + self.config.lease)),
            ),
            Heartbeat::Lost => (pb::HeartbeatOutcome::Lost, None),
            Heartbeat::Cancelled => (pb::HeartbeatOutcome::Cancelled, None),
        };
        Ok(Response::new(pb::HeartbeatResponse {
            outcome: outcome.into(),
            lease_expires_at: expires,
        }))
    }

    async fn append_rows(
        &self,
        request: Request<pb::AppendRowsRequest>,
    ) -> Result<Response<pb::AppendRowsResponse>, Status> {
        let (principal, _) = self.caller(&request).await?;
        let body = request.get_ref();
        let grant = self.grant(&body.task_id, &body.lease_token, &principal)?;
        if grant.phase != TaskPhase::Extract {
            return Err(Status::failed_precondition("only an extract sends rows"));
        }
        let rows = upload::ndjson(&body.rows, &self.config.upload)
            .map_err(|e| upload_status(&e, &grant))?;
        let target = self.target(&grant)?;
        match self.fence(&grant).await? {
            Heartbeat::Extended => {}
            Heartbeat::Lost => return Err(Status::failed_precondition("the lease is lost")),
            Heartbeat::Cancelled => {
                return Err(Status::failed_precondition("the job is cancelled"));
            }
        }
        let written = upload::write_batch(&target, &grant, body.seq, rows, &self.config.upload)
            .await
            .map_err(|e| upload_status(&e, &grant))?;
        Ok(Response::new(pb::AppendRowsResponse {
            rows: if written { body.rows.len() as u64 } else { 0 },
        }))
    }

    async fn report_erase(
        &self,
        request: Request<pb::ReportEraseRequest>,
    ) -> Result<Response<pb::ReportEraseResponse>, Status> {
        let (principal, _) = self.caller(&request).await?;
        let body = request.get_ref();
        let grant = self.grant(&body.task_id, &body.lease_token, &principal)?;
        if grant.phase != TaskPhase::Erase {
            return Err(Status::failed_precondition("only an erase reports batches"));
        }
        // Not the idempotency key: the caller chooses it and may build it from a record id.
        tracing::debug!(
            job = %grant.job(),
            task = %grant.task(),
            section = %grant.section,
            erased = body.erased,
            %principal,
            "tabula recorded an erase batch"
        );
        Ok(Response::new(pb::ReportEraseResponse {}))
    }

    async fn complete(
        &self,
        request: Request<pb::CompleteRequest>,
    ) -> Result<Response<pb::CompleteResponse>, Status> {
        let (principal, _) = self.caller(&request).await?;
        let body = request.get_ref();
        let grant = self.grant(&body.task_id, &body.lease_token, &principal)?;
        // A repeated Complete whose first answer was lost finds the lease gone and writes
        // nothing; the first one's part and record stand.
        if grant.phase == TaskPhase::Extract && self.fence(&grant).await? == Heartbeat::Lost {
            return Ok(Response::new(pb::CompleteResponse {
                outcome: pb::SettleOutcome::LeaseLost.into(),
            }));
        }
        let (completion, chunks) = self.complete_task(&grant, body).await?;
        let outcome = self
            .parts
            .jobs
            .complete(grant.task(), grant.lease(), completion, self.now())
            .await
            .map_err(store_status)?;
        // Only now are the batches spent: a settle that failed leaves them for the retry.
        if !chunks.is_empty() {
            let target = self.target(&grant)?;
            upload::discard(&target, &grant, &chunks).await;
        }
        Ok(Response::new(pb::CompleteResponse {
            outcome: settle(outcome).into(),
        }))
    }

    async fn fail(
        &self,
        request: Request<pb::FailRequest>,
    ) -> Result<Response<pb::FailResponse>, Status> {
        let (principal, _) = self.caller(&request).await?;
        let body = request.get_ref();
        let grant = self.grant(&body.task_id, &body.lease_token, &principal)?;
        let kind = match body.kind() {
            pb::FailureKind::Transient => FailureKind::Transient,
            pb::FailureKind::Permanent => FailureKind::Permanent,
            pb::FailureKind::NotReady => FailureKind::NotReady,
            pb::FailureKind::Unspecified => {
                return Err(Status::invalid_argument("kind is required"));
            }
        };
        let now = self.now();
        let not_before = convert::duration(body.retry_after.as_ref())?
            .map(|d| {
                time::Duration::try_from(d)
                    .ok()
                    .and_then(|d| now.checked_add(d))
                    .ok_or_else(|| Status::invalid_argument("retry_after is too far away"))
            })
            .transpose()?;
        let message = convert::scrub(&body.message, grant.secrets(), self.config.max_message);
        let outcome = self
            .parts
            .jobs
            .fail(grant.task(), grant.lease(), kind, &message, not_before, now)
            .await
            .map_err(store_status)?;
        Ok(Response::new(pb::FailResponse {
            outcome: settle(outcome).into(),
        }))
    }

    async fn release(
        &self,
        request: Request<pb::ReleaseRequest>,
    ) -> Result<Response<pb::ReleaseResponse>, Status> {
        let (principal, _) = self.caller(&request).await?;
        let body = request.get_ref();
        let grant = self.grant(&body.task_id, &body.lease_token, &principal)?;
        let outcome = self
            .parts
            .jobs
            .release(grant.task(), grant.lease(), self.now())
            .await
            .map_err(store_status)?;
        Ok(Response::new(pb::ReleaseResponse {
            outcome: settle(outcome).into(),
        }))
    }

    type WatchRestrictionsStream = Watch;

    async fn watch_restrictions(
        &self,
        request: Request<pb::WatchRestrictionsRequest>,
    ) -> Result<Response<Self::WatchRestrictionsStream>, Status> {
        let (_, scope) = self.caller(&request).await?;
        let after = request
            .get_ref()
            .after
            .as_deref()
            // An empty snapshot's `synced` carries an empty cursor: the start.
            .filter(|after| !after.is_empty())
            .map(str::parse::<RestrictionCursor>)
            .transpose()
            .map_err(|e| Status::invalid_argument(e.to_string()))?;
        Ok(Response::new(self.watch(scope, after)))
    }
}
