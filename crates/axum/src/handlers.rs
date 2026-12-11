//! The handlers, each with its OpenAPI operation.

use std::sync::Arc;

use axum::Json;
use axum::body::Body;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::response::{IntoResponse, Response};
use base64::Engine as _;
use http::request::Parts;
use http::{HeaderValue, Method, StatusCode, header};
use secrecy::ExposeSecret;
use serde::Deserialize;
use tabula_archive::Download;
use tabula_core::{
    ArtifactId, CreateOutcome, DownloadGrant, JobId, JobKind, JobRecord, JobStatus, Minted, NewJob,
    StoreError, SubjectRef, Ticket, TicketStore, VolumeRef, statutory_deadline,
};
use utoipa::OpenApi;
use uuid::Uuid;

use crate::RequestApi;
use crate::auth::Caller;
use crate::error::{ApiError, Problem};
use crate::policy::{Operation, RequestEvent};
use crate::views::{
    ExportCreated, RequestList, RequestSummary, RequestView, TicketView, VolumeView,
};

#[derive(OpenApi)]
#[openapi(
    info(
        title = "tabula request API",
        description = "A data subject's side of GDPR requests: request an export, follow it, \
                       mint download tickets and download. Every operation but the download \
                       acts for the caller the host authenticated; the download is authorised \
                       by its ticket, and a host that asks may still refuse the ticket's subject. The \
                       host may refuse any operation with an answer of its own, such as 403 \
                       when it wants a fresh sign-in."
    ),
    paths(
        request_export,
        list_requests,
        request_status,
        cancel_request,
        mint_ticket,
        download,
        openapi_document
    ),
    components(schemas(
        RequestView,
        RequestSummary,
        RequestList,
        VolumeView,
        ExportCreated,
        TicketView,
        Problem
    ))
)]
pub(crate) struct ApiDoc;

/// The path parameters, or not found for a path that does not decode (such as invalid UTF-8),
/// so that every answer is a problem document.
fn path<T>(extracted: Result<Path<T>, PathRejection>) -> Result<T, ApiError> {
    extracted
        .map(|Path(value)| value)
        .map_err(|_| ApiError::NotFound)
}

/// The authenticated caller. Runs before any query or path is validated, so an anonymous
/// request is answered `401` whatever else is wrong with it.
async fn authenticate(api: &RequestApi, parts: &Parts) -> Result<Caller, ApiError> {
    api.auth
        .caller(parts)
        .await
        .map_err(|_| ApiError::Unauthenticated)
}

/// Asks the host's [`crate::Authorize`] whether `caller` may perform `operation`.
async fn authorize(
    api: &RequestApi,
    caller: &Caller,
    operation: Operation,
    parts: &Parts,
) -> Result<(), ApiError> {
    api.authorize
        .authorize(caller, operation, parts)
        .await
        .map_err(ApiError::Denied)
}

/// The authenticated caller, once the host let it perform `operation`.
async fn caller(api: &RequestApi, parts: &Parts, operation: Operation) -> Result<Caller, ApiError> {
    let caller = authenticate(api, parts).await?;
    authorize(api, &caller, operation, parts).await?;
    Ok(caller)
}

fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

/// A job id from the path; one that does not parse is a job the caller does not have.
fn job_id(text: &str) -> Result<JobId, ApiError> {
    Uuid::parse_str(text)
        .map(JobId::from_uuid)
        .map_err(|_| ApiError::NotFound)
}

/// The caller's job: another subject's job is answered as if it did not exist.
async fn owned_job(
    api: &RequestApi,
    job: JobId,
    subject: &SubjectRef,
) -> Result<JobRecord, ApiError> {
    let record = api
        .jobs
        .job(job)
        .await
        .map_err(|err| ApiError::store(&err))?
        .ok_or(ApiError::NotFound)?;
    if record.subject.as_ref() != Some(subject) {
        return Err(ApiError::NotFound);
    }
    Ok(record)
}

async fn view(
    api: &RequestApi,
    record: JobRecord,
    subject: &SubjectRef,
) -> Result<RequestView, ApiError> {
    let volumes = if record.kind == JobKind::Export && record.status == JobStatus::Succeeded {
        api.tickets
            .volume_details(record.id, subject, api.clock.now())
            .await
            .map_err(|err| ApiError::store(&err))?
            .into_iter()
            .map(|d| VolumeView {
                volume: d.volume,
                format: d.format.as_str(),
                bytes: d.bytes,
                sha256: d.sha256,
                expires_at: d.expires_at,
                downloads_left: d.downloads_left,
            })
            .collect()
    } else {
        Vec::new()
    };
    Ok(RequestView {
        id: record.id.as_uuid(),
        kind: record.kind.as_str(),
        status: record.status.as_str(),
        deadline: record.deadline,
        deadline_extended: record.extension.is_some(),
        tasks_done: record.tasks_done,
        tasks_total: record.tasks_total,
        volumes,
        error: if api.policy.expose_failure_reason && record.status == JobStatus::Failed {
            record.error
        } else {
            None
        },
    })
}

/// Requests an export of the caller's data, or returns the one already in progress.
#[utoipa::path(
    post,
    path = "/exports",
    tag = "requests",
    responses(
        (status = 201, description = "The export was requested.", body = ExportCreated),
        (status = 200, description = "An export is already in progress; nothing was created.",
         body = ExportCreated),
        (status = 401, description = "Not authenticated.", body = Problem,
         content_type = "application/problem+json"),
        (status = 503, description = "The store is unavailable.", body = Problem,
         content_type = "application/problem+json"),
    )
)]
pub(crate) async fn request_export(
    State(api): State<RequestApi>,
    parts: Parts,
) -> Result<Response, ApiError> {
    let caller = caller(&api, &parts, Operation::RequestExport).await?;
    let now = api.clock.now();
    let id = JobId::new();
    let mut job = NewJob::new(
        JobKind::Export,
        Some(caller.subject.clone()),
        format!("api:{id}"),
        now,
        api.policy.singleton_class.clone(),
    );
    job.id = id;
    job.region = caller.region;
    job.priority = api.policy.priority;
    job.deadline = api
        .policy
        .statutory_deadline
        .then(|| statutory_deadline(now));
    job.max_attempts = api.policy.max_attempts;
    let (job, created) = match api
        .jobs
        .create_job_unless_active(job, now)
        .await
        .map_err(|err| ApiError::store(&err))?
    {
        CreateOutcome::Created => (id, true),
        CreateOutcome::Active(active) => (active, false),
    };
    api.audit
        .record(
            RequestEvent::ExportRequested {
                subject: caller.subject.clone(),
                job,
                created,
            },
            &parts,
        )
        .await;
    let record = owned_job(&api, job, &caller.subject).await?;
    let request = view(&api, record, &caller.subject).await?;
    let status = if created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok(no_store(
        (status, Json(ExportCreated { request, created })).into_response(),
    ))
}

/// Requests a listing returns when the query names no `limit`.
const DEFAULT_LIST_LIMIT: u32 = 20;
/// Most requests one listing returns.
const MAX_LIST_LIMIT: u32 = 100;

#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub(crate) struct ListParams {
    /// How many requests to return: 1 to 100, 20 by default.
    limit: Option<u32>,
}

/// The caller's requests, exports and erasures, newest first, with the volumes of finished
/// exports that can still be downloaded. An erasure that finished has forgotten its subject and
/// is no longer listed.
#[utoipa::path(
    get,
    path = "/requests",
    tag = "requests",
    params(ListParams),
    responses(
        (status = 200, description = "The caller's requests.", body = RequestList),
        (status = 400, description = "`limit` is not 1 to 100.", body = Problem,
         content_type = "application/problem+json"),
        (status = 401, description = "Not authenticated.", body = Problem,
         content_type = "application/problem+json"),
        (status = 503, description = "The store is unavailable.", body = Problem,
         content_type = "application/problem+json"),
    )
)]
pub(crate) async fn list_requests(
    State(api): State<RequestApi>,
    params: Result<Query<ListParams>, QueryRejection>,
    parts: Parts,
) -> Result<Response, ApiError> {
    const OUT_OF_RANGE: &str = "limit is 1 to 100";
    let caller = caller(&api, &parts, Operation::ListRequests).await?;
    let Query(params) = params.map_err(|_| ApiError::BadRequest(OUT_OF_RANGE))?;
    let limit = params.limit.unwrap_or(DEFAULT_LIST_LIMIT);
    if !(1..=MAX_LIST_LIMIT).contains(&limit) {
        return Err(ApiError::BadRequest(OUT_OF_RANGE));
    }
    let jobs = api
        .jobs
        .subject_jobs(&caller.subject, limit)
        .await
        .map_err(|err| ApiError::store(&err))?;
    let mut requests = Vec::with_capacity(jobs.len());
    for job in jobs {
        requests.push(RequestSummary {
            request: view(&api, job.record, &caller.subject).await?,
            created_at: job.created_at,
            finished_at: job.finished_at,
        });
    }
    Ok(no_store(Json(RequestList { requests }).into_response()))
}

/// One of the caller's requests, export or erasure, with the volumes of a finished export that
/// can still be downloaded.
#[utoipa::path(
    get,
    path = "/requests/{job}",
    tag = "requests",
    params(("job" = Uuid, Path, description = "The request's id.")),
    responses(
        (status = 200, description = "The request.", body = RequestView),
        (status = 401, description = "Not authenticated.", body = Problem,
         content_type = "application/problem+json"),
        (status = 404, description = "The caller has no such request.", body = Problem,
         content_type = "application/problem+json"),
        (status = 503, description = "The store is unavailable.", body = Problem,
         content_type = "application/problem+json"),
    )
)]
pub(crate) async fn request_status(
    State(api): State<RequestApi>,
    job: Result<Path<String>, PathRejection>,
    parts: Parts,
) -> Result<Response, ApiError> {
    let caller = authenticate(&api, &parts).await?;
    let job = job_id(&path(job)?)?;
    authorize(&api, &caller, Operation::ReadRequest(job), &parts).await?;
    let record = owned_job(&api, job, &caller.subject).await?;
    let request = view(&api, record, &caller.subject).await?;
    Ok(no_store(Json(request).into_response()))
}

/// Cancels one of the caller's exports, and purges its volumes if it already ended, so the
/// subject can withdraw an archive before it expires.
#[utoipa::path(
    delete,
    path = "/requests/{job}",
    tag = "requests",
    params(("job" = Uuid, Path, description = "The request's id.")),
    responses(
        (status = 204, description = "The export is cancelled. If it had succeeded, its volumes are \
                                      purged, unless the store does not implement purging."),
        (status = 401, description = "Not authenticated.", body = Problem,
         content_type = "application/problem+json"),
        (status = 404, description = "The caller has no such request.", body = Problem,
         content_type = "application/problem+json"),
        (status = 409, description = "The request is an erasure, which cannot be cancelled.",
         body = Problem, content_type = "application/problem+json"),
        (status = 503, description = "The store is unavailable.", body = Problem,
         content_type = "application/problem+json"),
    )
)]
pub(crate) async fn cancel_request(
    State(api): State<RequestApi>,
    job: Result<Path<String>, PathRejection>,
    parts: Parts,
) -> Result<Response, ApiError> {
    let caller = authenticate(&api, &parts).await?;
    let job = job_id(&path(job)?)?;
    authorize(&api, &caller, Operation::CancelRequest(job), &parts).await?;
    let record = owned_job(&api, job, &caller.subject).await?;
    if record.kind == JobKind::Erase {
        return Err(ApiError::NotCancellable);
    }
    match api.jobs.cancel_job(record.id, api.clock.now()).await {
        Ok(()) => {}
        Err(StoreError::NotCancellable(_)) => return Err(ApiError::NotCancellable),
        Err(StoreError::JobNotFound(_)) => return Err(ApiError::NotFound),
        Err(err) => return Err(ApiError::store(&err)),
    }
    api.audit
        .record(
            RequestEvent::ExportCancelled {
                subject: caller.subject.clone(),
                job,
            },
            &parts,
        )
        .await;
    // After the cancel, and whatever status was read before it: an export that succeeded in
    // between is left alone by the cancel and purged here, so neither order leaves it
    // downloadable. Only a succeeded export is purged; a failed one stays retryable.
    let purged = api
        .tickets
        .purge_volumes(job, api.clock.now())
        .await
        .map_err(|err| ApiError::store(&err))?;
    if purged > 0 {
        api.audit
            .record(
                RequestEvent::VolumesPurged {
                    subject: caller.subject,
                    job,
                    volumes: purged,
                },
                &parts,
            )
            .await;
    }
    Ok(no_store(StatusCode::NO_CONTENT.into_response()))
}

/// Mints a single-use ticket for one download of one volume of the caller's export.
#[utoipa::path(
    post,
    path = "/requests/{job}/volumes/{volume}/tickets",
    tag = "downloads",
    params(
        ("job" = Uuid, Path, description = "The export's id."),
        ("volume" = u32, Path, description = "The volume's number, from 1."),
    ),
    responses(
        (status = 201, description = "The ticket. Redeem it at `download` before it expires.",
         body = TicketView),
        (status = 401, description = "Not authenticated.", body = Problem,
         content_type = "application/problem+json"),
        (status = 404, description = "The caller has no such volume.", body = Problem,
         content_type = "application/problem+json"),
        (status = 410, description = "The volume expired, was purged or has no downloads left.",
         body = Problem, content_type = "application/problem+json"),
        (status = 503, description = "The store is unavailable.", body = Problem,
         content_type = "application/problem+json"),
    )
)]
pub(crate) async fn mint_ticket(
    State(api): State<RequestApi>,
    params: Result<Path<(String, String)>, PathRejection>,
    parts: Parts,
) -> Result<Response, ApiError> {
    let caller = authenticate(&api, &parts).await?;
    let (job, volume) = path(params)?;
    let job = job_id(&job)?;
    let volume: u32 = volume.parse().map_err(|_| ApiError::NotFound)?;
    authorize(&api, &caller, Operation::MintTicket { job, volume }, &parts).await?;
    let now = api.clock.now();
    let ttl = api.policy.ticket_ttl;
    let minted = api
        .hasher
        .mint(
            api.tickets.as_ref(),
            VolumeRef {
                job,
                volume,
                subject: &caller.subject,
            },
            ttl,
            now,
        )
        .await
        .map_err(|err| ApiError::store(&err))?;
    let ticket = match minted {
        Minted::Ticket(ticket) => ticket,
        Minted::NotFound => return Err(ApiError::NotFound),
        Minted::Unavailable => return Err(ApiError::Gone),
    };
    let view = TicketView {
        download: format!("downloads/{}", ticket.expose()),
        ticket: ticket.expose().to_owned(),
        expires_at: now + ttl,
    };
    api.audit
        .record(
            RequestEvent::TicketMinted {
                subject: caller.subject,
                job,
                volume,
                expires_at: view.expires_at,
            },
            &parts,
        )
        .await;
    Ok(no_store((StatusCode::CREATED, Json(view)).into_response()))
}

/// Redeems a download ticket: streams the volume, or redirects to a short-lived URL for it.
/// The ticket is spent either way; no caller is needed, but the host is asked about the ticket's
/// subject. `HEAD` is refused, as it would spend the ticket without delivering anything.
///
/// One `Range: bytes=` range resumes a streamed download with `206`; a range past the end answers
/// `416`, and several ranges get the whole volume. Each request spends a ticket and counts one
/// download; a request that delivers nothing gives it back.
#[utoipa::path(
    get,
    path = "/downloads/{ticket}",
    tag = "downloads",
    params(("ticket" = String, Path, description = "A ticket from the tickets operation.")),
    responses(
        (status = 200, description = "The volume. `Content-Digest` and `Repr-Digest` carry its \
                                      sha256 (RFC 9530).", content_type = "application/zip",
         body = Vec<u8>),
        (status = 206, description = "The range asked for. `Repr-Digest` carries the whole \
                                      volume's sha256.", content_type = "application/zip",
         body = Vec<u8>),
        (status = 302, description = "The volume, at the URL in `Location`, valid for minutes."),
        (status = 404, description = "No such ticket, or it was spent or expired.",
         body = Problem, content_type = "application/problem+json"),
        (status = 416, description = "The range starts past the end of the volume; the download \
                                      is not counted.", body = Problem,
         content_type = "application/problem+json"),
        (status = 503, description = "The volume could not be opened, or the host did not \
                                      answer about the download in time; the download is not \
                                      counted.", body = Problem,
         content_type = "application/problem+json"),
    )
)]
pub(crate) async fn download(
    State(api): State<RequestApi>,
    method: Method,
    ticket: Result<Path<String>, PathRejection>,
    parts: Parts,
) -> Result<Response, ApiError> {
    let range = parts
        .headers
        .get(header::RANGE)
        .and_then(|v| v.to_str().ok())
        .and_then(ByteRange::parse);
    if method == Method::HEAD {
        let mut refused = StatusCode::METHOD_NOT_ALLOWED.into_response();
        refused
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_static("GET"));
        return Ok(no_store(refused));
    }
    let ticket = path(ticket)?;
    let ticket = Ticket::parse(&ticket).map_err(|_| ApiError::NotFound)?;
    let grant = api
        .hasher
        .redeem(api.tickets.as_ref(), &ticket, api.clock.now())
        .await
        .map_err(|err| ApiError::store(&err))?
        .ok_or(ApiError::NotFound)?;
    // The redemption counted one download; every answer below that delivers nothing gives it
    // back, and so does a request dropped before it answers.
    let pending = Undelivered::new(&api, &grant);
    if let Err(err) = check_download(&api, &grant, &parts).await {
        pending.refund().await;
        return Err(err);
    }
    let span = match range.map(|r| r.resolve(grant.bytes)) {
        None => None,
        Some(Some(span)) => Some(span),
        Some(None) => {
            pending.refund().await;
            return Err(ApiError::RangeNotSatisfiable { size: grant.bytes });
        }
    };
    let opened = match span {
        Some((start, end)) => {
            api.delivery
                .open_range(&api.blobs, api.keys.as_ref(), &grant, start, end)
                .await
        }
        None => {
            api.delivery
                .open(&api.blobs, api.keys.as_ref(), &grant)
                .await
        }
    };
    let download = match opened {
        Ok(download) => download,
        Err(err) => {
            tracing::error!(error = %err, artifact = %grant.artifact, "a volume could not be opened");
            pending.refund().await;
            return Err(ApiError::Unavailable);
        }
    };
    pending.delivered();
    api.audit
        .record(
            RequestEvent::Downloaded {
                subject: grant.subject.clone(),
                job: grant.job,
                volume: grant.volume,
            },
            &parts,
        )
        .await;
    let mut response = match download {
        Download::Redirect { url } => {
            let location = HeaderValue::from_str(url.expose_secret()).map_err(|_| {
                tracing::error!("a presigned URL is not a valid header value");
                ApiError::Unavailable
            })?;
            let mut response = StatusCode::FOUND.into_response();
            response.headers_mut().insert(header::LOCATION, location);
            response
        }
        Download::Stream {
            body,
            bytes,
            file_name,
        } => streamed(Body::from_stream(body), bytes, &file_name, &grant, span),
        _ => return Err(ApiError::Unavailable),
    };
    // The ticket, and a presigned URL, must not travel on in a `Referer`.
    response.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    Ok(no_store(response))
}

/// Asks the host about a redeemed download, when it asks about downloads, within the policy's
/// timeout.
async fn check_download(
    api: &RequestApi,
    grant: &DownloadGrant,
    parts: &Parts,
) -> Result<(), ApiError> {
    if !api.authorize.asks_about_downloads() {
        return Ok(());
    }
    let operation = Operation::Download {
        job: grant.job,
        volume: grant.volume,
    };
    let subject = Caller::new(grant.subject.clone());
    let check = api.authorize.authorize(&subject, operation, parts);
    let Ok(answer) = tokio::time::timeout(api.policy.download_check_timeout, check).await else {
        tracing::warn!(artifact = %grant.artifact, "the host did not answer about a download in time");
        return Err(ApiError::Unavailable);
    };
    answer.map_err(ApiError::Denied)
}

/// The response for a streamed volume, or the `span` of it, `bytes` long.
fn streamed(
    body: Body,
    bytes: u64,
    file_name: &str,
    grant: &DownloadGrant,
    span: Option<(u64, u64)>,
) -> Response {
    let mut response = body.into_response();
    if span.is_some() {
        *response.status_mut() = StatusCode::PARTIAL_CONTENT;
    }
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/zip"),
    );
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(bytes));
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    if let Some(digest) = rfc9530_digest(&grant.sha256) {
        // A range is part of the volume: only `Repr-Digest` describes it (RFC 9530 §3).
        if span.is_none() {
            headers.insert(CONTENT_DIGEST, digest.clone());
        }
        headers.insert(REPR_DIGEST, digest);
    } else {
        tracing::error!(artifact = %grant.artifact, "a stored sha256 is not 64 hex digits");
    }
    if let Some((start, end)) = span {
        let range = format!("bytes {start}-{}/{}", end - 1, grant.bytes);
        if let Ok(range) = HeaderValue::from_str(&range) {
            headers.insert(header::CONTENT_RANGE, range);
        }
    }
    if let Ok(disposition) = HeaderValue::from_str(&format!(
        "attachment; filename=\"{}\"",
        safe_file_name(file_name)
    )) {
        headers.insert(header::CONTENT_DISPOSITION, disposition);
    }
    response
}

const CONTENT_DIGEST: header::HeaderName = header::HeaderName::from_static("content-digest");
const REPR_DIGEST: header::HeaderName = header::HeaderName::from_static("repr-digest");

/// Gives back the download a redemption counted, for an answer that delivers nothing.
/// A download a redemption counted and nothing has delivered yet: given back unless
/// [`delivered`](Self::delivered), also when the request is dropped mid-way.
struct Undelivered {
    tickets: Arc<dyn TicketStore>,
    artifact: ArtifactId,
    armed: bool,
}

impl Undelivered {
    fn new(api: &RequestApi, grant: &DownloadGrant) -> Self {
        Self {
            tickets: Arc::clone(&api.tickets),
            artifact: grant.artifact,
            armed: true,
        }
    }

    /// Gives the download back before answering.
    async fn refund(mut self) {
        self.armed = false;
        refund(self.tickets.as_ref(), self.artifact).await;
    }

    /// The volume was opened: the download stays counted.
    fn delivered(mut self) {
        self.armed = false;
    }
}

impl Drop for Undelivered {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        // A dropped request cannot await, so the refund runs on its own task.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            tracing::error!(artifact = %self.artifact, "a dropped download could not be refunded outside a runtime");
            return;
        };
        let tickets = Arc::clone(&self.tickets);
        let artifact = self.artifact;
        drop(runtime.spawn(async move { refund(tickets.as_ref(), artifact).await }));
    }
}

/// Gives back the download a redemption of `artifact` counted.
async fn refund(tickets: &dyn TicketStore, artifact: ArtifactId) {
    if let Err(err) = tickets.refund_download(artifact).await {
        tracing::error!(error = %err, "the download could not be refunded");
    }
}

/// The RFC 9530 `sha-256` field value for a lowercase hex sha256, or `None` when it is not one.
fn rfc9530_digest(sha256: &str) -> Option<HeaderValue> {
    if sha256.len() != 64 {
        return None;
    }
    let bytes = (0..32)
        .map(|at| {
            sha256
                .get(at * 2..at * 2 + 2)
                .and_then(|pair| u8::from_str_radix(pair, 16).ok())
        })
        .collect::<Option<Vec<u8>>>()?;
    let encoded = base64::engine::general_purpose::STANDARD.encode(bytes);
    HeaderValue::from_str(&format!("sha-256=:{encoded}:")).ok()
}

/// One byte range from a `Range` header, before the volume's size is applied.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ByteRange {
    /// `bytes=a-b`, both inclusive.
    Bounded(u64, u64),
    /// `bytes=a-`.
    From(u64),
    /// `bytes=-n`: the last `n` bytes.
    Suffix(u64),
}

impl ByteRange {
    /// The single range in `header`, or `None` for a header to ignore: another unit, a malformed
    /// range, or several ranges, which get the whole volume (RFC 9110 §14.2 lets a server ignore
    /// `Range`).
    fn parse(header: &str) -> Option<Self> {
        let spec = header.trim().strip_prefix("bytes=")?.trim();
        if spec.contains(',') {
            return None;
        }
        let (first, last) = spec.split_once('-')?;
        let number = |text: &str| -> Option<u64> {
            let text = text.trim();
            (!text.is_empty() && text.bytes().all(|b| b.is_ascii_digit()))
                .then(|| text.parse().ok())
                .flatten()
        };
        match (first.trim().is_empty(), last.trim().is_empty()) {
            (true, false) => Some(Self::Suffix(number(last)?)),
            (false, true) => Some(Self::From(number(first)?)),
            (false, false) => {
                let (a, b) = (number(first)?, number(last)?);
                (a <= b).then_some(Self::Bounded(a, b))
            }
            (true, true) => None,
        }
    }

    /// The half-open span this range covers in `size` bytes, or `None` when it cannot be
    /// satisfied.
    fn resolve(self, size: u64) -> Option<(u64, u64)> {
        let (start, end) = match self {
            Self::Bounded(a, b) => (a, b.saturating_add(1).min(size)),
            Self::From(a) => (a, size),
            Self::Suffix(n) => (size.saturating_sub(n), size),
        };
        (start < end).then_some((start, end))
    }
}

/// The name with every character outside `[A-Za-z0-9._-]` replaced, so it is safe inside a
/// quoted `Content-Disposition` parameter.
fn safe_file_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

/// This API's OpenAPI 3.1 document.
#[utoipa::path(
    get,
    path = "/openapi.json",
    tag = "meta",
    responses((status = 200, description = "The OpenAPI document.", content_type = "application/json"))
)]
pub(crate) async fn openapi_document() -> Response {
    Json(ApiDoc::openapi()).into_response()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_names_are_reduced_to_safe_characters() {
        assert_eq!(safe_file_name("export-001.zip"), "export-001.zip");
        assert_eq!(safe_file_name("a\"b\r\n.zip"), "a_b__.zip");
    }

    #[test]
    fn a_single_byte_range_parses_and_anything_else_is_ignored() {
        assert_eq!(
            ByteRange::parse("bytes=0-99"),
            Some(ByteRange::Bounded(0, 99))
        );
        assert_eq!(ByteRange::parse("bytes=100-"), Some(ByteRange::From(100)));
        assert_eq!(ByteRange::parse("bytes=-5"), Some(ByteRange::Suffix(5)));
        assert_eq!(
            ByteRange::parse(" bytes= 7 - 9 "),
            Some(ByteRange::Bounded(7, 9))
        );
        for ignored in [
            "bytes=0-1,5-9",
            "items=0-1",
            "bytes=9-1",
            "bytes=-",
            "bytes=a-b",
            "bytes=+1-2",
            "bytes=99999999999999999999999-",
            "",
        ] {
            assert_eq!(ByteRange::parse(ignored), None, "{ignored:?}");
        }
    }

    #[test]
    fn a_range_resolves_against_the_size_or_is_unsatisfiable() {
        assert_eq!(ByteRange::Bounded(0, 9).resolve(100), Some((0, 10)));
        assert_eq!(ByteRange::Bounded(90, 500).resolve(100), Some((90, 100)));
        assert_eq!(ByteRange::From(99).resolve(100), Some((99, 100)));
        assert_eq!(ByteRange::Suffix(500).resolve(100), Some((0, 100)));
        assert_eq!(ByteRange::From(100).resolve(100), None);
        assert_eq!(ByteRange::Bounded(100, 200).resolve(100), None);
        assert_eq!(ByteRange::Suffix(0).resolve(100), None);
    }

    #[test]
    fn the_digest_is_the_rfc_9530_form() {
        // sha256 of the empty string.
        let hex = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
        assert_eq!(
            rfc9530_digest(hex).as_ref().and_then(|v| v.to_str().ok()),
            Some("sha-256=:47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU=:")
        );
        for bad in ["", "e3", "zz", &hex[1..], "\u{20ac}\u{20ac}\u{20ac}"] {
            assert!(rfc9530_digest(bad).is_none(), "{bad:?} was accepted");
        }
    }
}
