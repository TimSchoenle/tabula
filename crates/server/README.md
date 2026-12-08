# tabula-server

tabula as a service: the task API that remote workers, in any language, claim their sections'
work from. A claim through it is a claim in the job store, under the same leases, retries and
deferrals an embedded worker gets. The contract is `tabula.task.v1` in
[`tabula-proto`](../proto/README.md).

```rust,ignore
let api = TaskApi::new(
    TaskApiParts {
        jobs: store.clone(),          // JobStore
        catalog: store.clone(),       // SectionCatalog
        restrictions: store.clone(),  // RestrictionFeed
        blobs,                        // BlobStores
        keys,                         // KeyProvider that unwraps part keys
        auth: Arc::new(FallbackAuthenticator::new(
            Arc::new(JwtAuthenticator::new(JwtPolicy::new(issuer, "tabula"), Arc::new(jwks))),
            Arc::new(TokenReviewAuthenticator::in_cluster("tabula", Duration::from_secs(5))?),
        )),
        scopes: Scopes::new([(Principal::new("system:serviceaccount:billing:worker"),
                              Scope::new(["invoices", "payments"]))]),
        grants: GrantKey::new(&lease_token_key)?,
        clock: Arc::new(SystemClock),
    },
    TaskApiConfig::default(),
)?;
let service = TaskServiceServer::new(api);
```

## Calls

| RPC | What the server does |
|---|---|
| `RegisterSection` | Checks the protocol version (its own major, at its minor or the one before) and the caller's scope, then registers the section in the catalog. Another owner, a lower version, or a policy change at the same version is refused. Answers the task class, `svc.<name>`. |
| `Claim` | Claims up to `max` tasks of the caller's registered sections, waiting up to `wait` (capped at `max_wait`, 20 s by default). Each task carries the subject id and, when the section names a namespace, the identifier in it. |
| `Heartbeat` | Extends the lease, or answers `LOST` / `CANCELLED`. |
| `AppendRows` | Checks each row (a JSON object on one line, within the size limits), extends the lease (refusing a lost one), seals the batch with the job's part key and stores it. A replayed `seq` is ignored; a gap is refused. An export without a part key is never handed to a remote worker. |
| `ReportErase` | Logged per batch. |
| `Complete` | A plan's partitions become extract tasks; an extract's batches are joined into one sealed part under a key of its own, whose row count must match the worker's. The batches are deleted once the store has the settle, so a failed settle can be retried; a repeat after a settle answers `LEASE_LOST` and writes nothing. |
| `Fail` | Records the failure; the message is capped and scrubbed of the subject id and identifier. |
| `Release` | Hands the task back without spending its attempt. |
| `WatchRestrictions` | Without `after`: the restrictions in force of the tenants in the caller's scope, a `synced` marker once caught up, then every change. With `after` (any cursor it sent, the `synced` one included): the changes after it, with no `synced` marker. |

## Tracing

`TraceContextLayer` (`Server::builder().layer(TraceContextLayer)`) runs each call in a
`tabula.rpc` span with the call's path and, when the caller sent a valid W3C `traceparent`, its
`trace_id` and `parent_id`; the parsed `TraceParent` is in the request's extensions for a host
that links it to its own tracer. `tabula-remote` sends one per task. The `tabula-server` binary
installs the layer.

## Credentials

Every call carries `authorization: Bearer <jwt>`.

- `JwtAuthenticator` checks the signature against the issuer's JWKS (`HttpJwks` discovers it
  through `/.well-known/openid-configuration`, or takes `jwks_uri`), and `iss`, `aud`, `exp`,
  `nbf` and `sub`. Only asymmetric algorithms are accepted. Keys are fetched again when 5
  minutes old or when a token names an unknown key, with fetches (failed ones too) at least
  30 s apart. While the issuer is unreachable the cached keys stay in use, and a token naming a
  key they lack cannot be checked rather than being refused, so `FallbackAuthenticator` asks
  the API server.
- `TokenReviewAuthenticator` asks the Kubernetes API server. The server's ServiceAccount then
  needs `create` on `tokenreviews.authentication.k8s.io` (the `system:auth-delegator`
  ClusterRole).
- `FallbackAuthenticator` uses the second only when the first cannot check a token at all; a
  refused token stays refused.

In Kubernetes, mount a projected ServiceAccount token with audience `tabula` into each service.
Discovery on the API server's issuer needs the `system:service-account-issuer-discovery`
ClusterRole bound to the server's ServiceAccount, unless the issuer is public. The principal is
the token's `sub`, such as `system:serviceaccount:billing:worker`, and it must have a `Scope`.

## Replicas

Replicas share only the database and the blob stores. The lease token a worker gets is the
claim's context sealed with AES-256-GCM under `GrantKey`, which every replica must share. An
extract's rows are stored one sealed chunk per batch and joined into the part on `Complete`;
chunks of a claim that never completes are under the job's prefix and go with its blob sweeps.

A part is capped at `UploadLimits::max_part_bytes` (64 MiB by default); the archive's volume
cap is checked against it, and a section whose partition outgrows it fails that task and must
plan smaller partitions.

## Engine

`Engine` runs the server's own workers over the catalog. Every `refresh` (30 s) it marks sections
whose service has neither claimed nor registered for `gone_after` (a day) gone, reads the catalog, and when it changed,
drains its workers and starts them again on the new registry: each remote section is a
`RemoteSection` proxy in `svc.<name>`, whose work only its service runs, while the engine plans
jobs, assembles volumes (`ArchiveFinisher`) and finalizes erasures. A gone section's tasks
follow `GonePolicy`: `Fail` fails the job, `SkipExports` leaves the section out of exports;
erasures of a gone section always fail. `HostAuthenticate` lets listed host backends call
`tabula-axum`'s request API for a subject named in a header.

The binary that wires all of this to a configuration is in
[apps/server/](../../apps/server/README.md).

Not here yet: row JSON Schema validation, and audit events per register, claim and settle.
