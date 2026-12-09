# tabula-remote

Serve tabula sections from another service. A service implements `Section` (and
`SectionEraser`) from `tabula-core` exactly as an embedded host does, and `RemoteWorker` serves
them for `tabula-server` over the task API (`tabula.task.v1`, see
[`tabula-proto`](../proto/README.md)).

```rust,ignore
let channel = tonic::transport::Endpoint::from_static("http://tabula-server:50051")
    .connect()
    .await?;
// A projected ServiceAccount token with audience `tabula`, read again as the kubelet rotates it.
let client = TaskClient::new(channel, Arc::new(TokenFile::new("/var/run/secrets/tabula/token")));
let worker = RemoteWorker::new(
    client.clone(),
    [RemoteSection::new(Arc::new(Invoices::new(pool.clone())), 1)
        .with_eraser(Arc::new(InvoiceEraser::new(pool)))],
    RemoteWorkerConfig::default(),
)?;
let restrictions = Restrictions::watch(client, Duration::from_secs(60), shutdown.clone());
worker.run(shutdown).await?;
```

## What the worker does

1. **Registers** each section with its version, description, policies, namespace, timeout and
   erase order. Raise the version with every change to how the section is exported or erased:
   the server refuses a policy change at the same version, a lower version, and a section that
   another credential owns or that is outside this credential's scope. A refusal ends `run`; an
   unreachable server is retried with backoff.
2. **Claims** tasks of its sections' classes (`svc.<name>`) with a long poll, up to
   `concurrency` at once.
3. **Runs** each task under its lease, heartbeating at a third of what is left of it. When the
   server answers that the lease was lost or the job cancelled, the task's cancellation token
   fires and its work is dropped.
   - *plan*: `Section::plan`; the partitions are sent with `Complete`.
   - *extract*: `Section::extract`; rows are sent in batches (`batch_rows`, `batch_bytes`),
     each with the next sequence number, so a lost answer is retried without duplicating rows.
     A row must be a JSON object; its text is kept as written, so 64-bit ids stay exact.
   - *erase*: `SectionEraser::erase` until a batch removes nothing, each batch reported.
   - *verify*: `SectionEraser::verify_erased`; remaining rows fail the attempt.
4. **Settles**: `Complete`, or `Fail` with the section error's kind (`Transient`, `Permanent`,
   `NotReady`) and `retry_after`. The server caps and scrubs the message, but a section must
   still keep subject data out of it.

On shutdown, claiming stops and running tasks are released without spending an attempt.

The section's `timeout` applies to each plan, extract, erase batch and verify call here as it
does in the embedded runtime.

## Restrictions

`Restrictions::watch` follows `WatchRestrictions` for the tenants the credential may watch,
reconnecting from its last cursor. `is_restricted` answers from memory, and refuses
(`RestrictionsError`) until the first snapshot arrived, and once the copy has not been current
for longer than the allowed staleness: the stream is down, a reopened stream has not yet replayed
what it missed, or the watch stopped. Treat a refusal as restricted.

## Transport and credentials

`TaskClient` takes a `tonic::transport::Channel` the service builds, so TLS roots, keepalive and
timeouts are the service's choice; enable the tonic TLS feature it needs in its own manifest.
Every call carries the token from a `TokenSource`: `TokenFile` for a projected token, or
`StaticToken`.

A job planned before a section first registers does not include it: register (deploy the
service) before the first job that needs the section.

## Tracing

Each task runs in a fresh W3C trace: the worker logs inside a `tabula.task` span with its
`trace_id`, and every call it makes for the task carries that trace in a `traceparent` header,
which `tabula-server` records on its own span for the call. Grep both sides' logs for one
`trace_id` to follow a task. A service with its own tracer (OpenTelemetry, say) builds its
client with `TaskClient::with_trace_source` and hands out its current context instead, so the
server joins its traces; the worker then starts no trace and opens no `tabula.task` span of its
own. Only `traceparent` is sent, never `tracestate`.
