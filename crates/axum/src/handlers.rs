//! The handlers, each with its OpenAPI operation.

use axum::Json;
use axum::body::Body;
use axum::extract::rejection::{PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::response::{IntoResponse, Response};
use http::request::Parts;
use http::{HeaderValue, Method, StatusCode, header};
use secrecy::ExposeSecret;
use serde::Deserialize;
use tabula_archive::Download;
use tabula_core::{
    CreateOutcome, JobId, JobKind, JobRecord, JobStatus, Minted, NewJob, StoreError, SubjectRef,
    Ticket, VolumeRef, statutory_deadline,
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
                       by its ticket alone. The host may refuse any other operation with an \
                       answer of its own, such as 403 when it wants a fresh sign-in."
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
            .deliverables(record.id, subject, api.clock.now())
            .await
            .map_err(|err| ApiError::store(&err))?
            .into_iter()
            .map(|d| VolumeView {
                volume: d.volume,
                format: d.format.as_str(),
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

/// Cancels one of the caller's exports. Cancelling one that already ended changes nothing.
#[utoipa::path(
    delete,
    path = "/requests/{job}",
    tag = "requests",
    params(("job" = Uuid, Path, description = "The request's id.")),
    responses(
        (status = 204, description = "The export is cancelled, or had already ended."),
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
        Ok(()) => {
            api.audit
                .record(
                    RequestEvent::ExportCancelled {
                        subject: caller.subject,
                        job,
                    },
                    &parts,
                )
                .await;
            Ok(no_store(StatusCode::NO_CONTENT.into_response()))
        }
        Err(StoreError::NotCancellable(_)) => Err(ApiError::NotCancellable),
        Err(StoreError::JobNotFound(_)) => Err(ApiError::NotFound),
        Err(err) => Err(ApiError::store(&err)),
    }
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
/// The ticket is spent either way; no caller is needed. `HEAD` is refused, as it would spend
/// the ticket without delivering anything.
#[utoipa::path(
    get,
    path = "/downloads/{ticket}",
    tag = "downloads",
    params(("ticket" = String, Path, description = "A ticket from the tickets operation.")),
    responses(
        (status = 200, description = "The volume.", content_type = "application/zip",
         body = Vec<u8>),
        (status = 302, description = "The volume, at the URL in `Location`, valid for minutes."),
        (status = 404, description = "No such ticket, or it was spent or expired.",
         body = Problem, content_type = "application/problem+json"),
        (status = 503, description = "The volume could not be opened; the download is not \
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
    let opened = api
        .delivery
        .open(&api.blobs, api.keys.as_ref(), &grant)
        .await;
    let download = match opened {
        Ok(download) => download,
        Err(err) => {
            tracing::error!(error = %err, artifact = %grant.artifact, "a volume could not be opened");
            if let Err(err) = api.tickets.refund_download(grant.artifact).await {
                tracing::error!(error = %err, "the download could not be refunded");
            }
            return Err(ApiError::Unavailable);
        }
    };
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
        } => {
            let mut response = Body::from_stream(body).into_response();
            let headers = response.headers_mut();
            headers.insert(
                header::CONTENT_TYPE,
                HeaderValue::from_static("application/zip"),
            );
            headers.insert(header::CONTENT_LENGTH, HeaderValue::from(bytes));
            if let Ok(disposition) = HeaderValue::from_str(&format!(
                "attachment; filename=\"{}\"",
                safe_file_name(&file_name)
            )) {
                headers.insert(header::CONTENT_DISPOSITION, disposition);
            }
            response
        }
        _ => return Err(ApiError::Unavailable),
    };
    // The ticket, and a presigned URL, must not travel on in a `Referer`.
    response.headers_mut().insert(
        header::REFERRER_POLICY,
        HeaderValue::from_static("no-referrer"),
    );
    Ok(no_store(response))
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
}
