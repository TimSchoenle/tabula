# tabula-axum

An [axum](https://docs.rs/axum) router for the subject's side of [tabula](../../README.md)
requests, with its OpenAPI 3.1 description. The host mounts it, authenticates callers and runs
the server; the router calls the stores and `Delivery`.

| Method | Path | |
|---|---|---|
| `POST` | `/exports` | Requests an export for the caller (`201`), or returns the one in progress (`200`). |
| `GET` | `/requests/{job}` | One of the caller's requests, with the volumes it can still download. |
| `DELETE` | `/requests/{job}` | Cancels one of the caller's exports (`409` for an erasure). |
| `POST` | `/requests/{job}/volumes/{volume}/tickets` | Mints a single-use download ticket (`410` once the volume is gone). |
| `GET` | `/downloads/{ticket}` | Redeems a ticket: the volume, or a `302` to a presigned URL. Needs no caller. |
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
let app = axum::Router::new().nest("/privacy", api.router());
```

- `Authenticate` maps a request's head to a `Caller` (subject and region). The router trusts it
  for every ownership check and answers another subject's job as not found.
- `RequestPolicy` sets the singleton task class, attempts, priority, the statutory one-month
  deadline (on by default) and the ticket lifetime (5 minutes by default, at most an hour).
- Responses carry `Cache-Control: no-store`; downloads also `Referrer-Policy: no-referrer`. A
  volume that cannot be opened gives its counted download back and answers `503`.
- Errors are `application/problem+json` (RFC 9457) and name no subject; store failures are
  logged with `tracing` and answered with `503`.
- Erasures are followed but not requested: the host creates them in its own transaction that
  freezes the subject. The AES ZIP password is not served here; show it with
  `TicketStore::deliverable` and `tabula_archive::zip_password`.

The OpenAPI document is derived with [utoipa](https://docs.rs/utoipa) from the handlers and
response types, so it describes exactly what the router serves.
