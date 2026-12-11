# tabula-axum

An [axum](https://docs.rs/axum) router for the subject's side of [tabula](../../README.md)
requests, with its OpenAPI 3.1 description. The host mounts it, authenticates callers and runs
the server; the router calls the stores and `Delivery`.

| Method | Path | |
|---|---|---|
| `POST` | `/exports` | Requests an export for the caller (`201`), or returns the one in progress (`200`). |
| `GET` | `/requests` | The caller's requests, newest first (`?limit=`, 1 to 100, 20 by default). |
| `GET` | `/requests/{job}` | One of the caller's requests, with the volumes it can still download (size, sha256, expiry, downloads left). |
| `DELETE` | `/requests/{job}` | Cancels one of the caller's exports, or purges the volumes of one that succeeded (`409` for an erasure). |
| `POST` | `/requests/{job}/volumes/{volume}/tickets` | Mints a single-use download ticket (`410` once the volume is gone). |
| `GET` | `/downloads/{ticket}` | Redeems a ticket: the volume (or a `Range` of it), or a `302` to a presigned URL. Needs no caller; an `Authorize` that asks about downloads is asked about the ticket's subject. |
| `GET` | `/openapi.json` | The OpenAPI document. |

```rust,ignore
let api = RequestApi::new(
    Stores { jobs: store.clone(), tickets: store.clone(), blobs, keys },
    TicketHasher::new(TicketScheme::Sha256, None),
    Delivery::new(DeliveryChannel::HostStream, &archive_config, &blob_stores)?,
    Arc::new(MySessionAuth),
    Arc::new(SystemClock),
    RequestPolicy::new(TaskClass::new("control")?),
)?;
let api = api
    .with_authorize(Arc::new(MyStepUpPolicy)) // optional
    .with_audit(Arc::new(MyAuditLog)); // optional
let app = axum::Router::new().nest("/privacy", api.router());
```

- `Authenticate` maps a request's head to a `Caller` (subject and region). The router trusts it
  for every ownership check and answers another subject's job as not found.
- `Authorize` (optional) is asked before every operation, with the caller and an `Operation`,
  and can refuse it with any response: a `403` asking for step-up, a `404` for a feature that is
  off. The router adds `Cache-Control: no-store` and sends it as it is. An `Authorize` whose
  `asks_about_downloads` returns true (off by default, as in 1.1) is also asked
  `Operation::Download` once a ticket is redeemed, with the ticket's subject as the caller, so a
  host can refuse an account suspended since. A refusal, or no answer within
  `RequestPolicy::download_check_timeout` (10 s, a `503`), gives the download back but not the
  ticket; so does a client that hangs up first.
- `Audit` (optional) hears of every change: an export requested, cancelled, a ticket minted, a
  volume downloaded. It runs after the change is stored and cannot fail the request.
- The listing needs `JobStore::subject_jobs`, which the Postgres and in-memory stores implement;
  a store written against 1.0 answers it with `StoreError::Backend` until it does.
- Volume details and the early purge use `TicketStore::volume_details` and
  `TicketStore::purge_volumes`, which the Postgres and in-memory stores implement; a store written
  against 1.1 shows the volume number and format only, and purges nothing.
- `RequestPolicy` sets the singleton task class, attempts, priority, the statutory one-month
  deadline (on by default) and the ticket lifetime (5 minutes by default, at most an hour).
  `expose_failure_reason` (off by default) shows a failed request's error text as `error`: it is
  whatever a section or the host recorded, so turn it on only when that text is fit for the
  subject.
- Responses carry `Cache-Control: no-store`; downloads also `Referrer-Policy: no-referrer`. A
  volume that cannot be opened gives its counted download back and answers `503`.
- A streamed download takes one `Range: bytes=` range and answers `206` with `Content-Range`;
  each request spends a ticket and counts a download. A range past the end answers `416` and
  costs nothing; several ranges get the whole volume. `Repr-Digest` carries the volume's sha256
  (RFC 9530), and `Content-Digest` too on a full `200`. A redirected volume ignores `Range`: the
  subject's client asks the store for it.
- Errors are `application/problem+json` (RFC 9457) and name no subject; store failures are
  logged with `tracing` and answered with `503`.
- Erasures are followed but not requested: the host creates them in its own transaction that
  freezes the subject. The AES ZIP password is not served here; show it with
  `TicketStore::deliverable` and `tabula_archive::zip_password`.

The OpenAPI document is derived with [utoipa](https://docs.rs/utoipa) from the handlers and
response types, so it describes exactly what the router serves.
