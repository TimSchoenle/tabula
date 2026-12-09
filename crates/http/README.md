# tabula-http

HTTP helpers for [tabula](../../README.md) sections whose data sits with a third-party
processor: payment, email, CRM, support desk. Helpers, not a framework: the host still implements
`Section` and `SectionEraser`, and plugs its own HTTP client in as a `Transport`, so credentials,
TLS and proxies never pass through this crate.

- `ApiClient`: origin pinning (every URL the API returns must stay on the configured scheme,
  host and port), a per-request timeout, a body limit, a per-process `governor` rate limiter and
  bounded full-jitter retries for idempotent requests. A `Retry-After` longer than the retry
  ceiling goes back to the engine, which reschedules the task and frees the worker.
- `classify`: 2xx is `Ok`; 408, 425, 429 and 5xx are transient with `Retry-After`; 401 and 403
  are permanent ("credentials rejected"); everything else is permanent. Messages name the
  section, method, path template and status only.
- `Paginator` over a `PageSource`, with `sources::OffsetLimit`, `sources::CursorField` and
  `sources::LinkHeader` (RFC 8288). Walks are bounded in pages and items, a repeated cursor ends
  them with an error, and `PageSource::map` drops fields before they reach the export.
- `time_windows`: splits `[from, as_of)` into partitions, so a failed partition is cheap to redo.
- `ApiEraser` for `ErasePolicy::Processor`, in three shapes: a synchronous delete, a delete by
  query, and an asynchronous erasure job that defers the erase task (without spending attempts)
  until the job is done or the job's deadline passes, so dependent erasers wait for it. Requests
  carry an idempotency key made of the job and the section, so a replay reuses the processor's
  job; the job shape refuses to run without one unless the processor deduplicates starts itself
  (`EraseShape::replay_safe_start`).
- `WebhookDispatcher`: posts job events from the store's `EventOutbox` to endpoints, signed as
  Standard Webhooks do, with a cursor per endpoint and exponential backoff for failures.
- `metrics`: `tabula_api_requests_total`, `tabula_api_request_duration_seconds`,
  `tabula_api_rate_limit_wait_seconds`, `tabula_webhook_deliveries_total`.

Features: `serde` and `describe` for `ApiSettings` and `WebhookSettings` (see the
[repository README](../../README.md#configuration)), `testing` for `mock::MockTransport`, a
scripted transport for testing sections without a network, and `reqwest` for `ReqwestTransport`
over a `reqwest::Client` the host builds (redirects off, from `ReqwestTransport::builder`). The
`reqwest` feature chooses no TLS backend: enable one on the host's own `reqwest` dependency. Feature `metrics` (on by default) records to the `metrics` facade; without it the crate does
not depend on `metrics` and records nothing.

`examples/paginate.rs` walks a cursor-paginated API inside an `extract` against the mock
transport: `cargo run -p tabula-http --example paginate --features testing`.
