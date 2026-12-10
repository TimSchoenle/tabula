# tabula-server (binary)

The process that runs tabula as a service: the gRPC task API remote workers call
(`tabula.task.v1.TaskService`), the engine that plans, assembles and settles their jobs from the
section catalog, the sweeper, and optionally the HTTP request API (`tabula-axum`) that host
backends call for their subjects. Every replica runs the same process; replicas share only
Postgres and the blob stores, so they scale out behind any gRPC-aware load balancer.

Both servers speak plaintext (h2c gRPC and HTTP/1.1) and listen on all interfaces by default,
and both carry bearer tokens. Terminate TLS in front of them (the load balancer or ingress) and
keep the hop from there to the pods on a network only the cluster reaches, or encrypt it with
a service mesh's mTLS; never expose either port directly.

This is a workspace of its own, like `examples/terrace/`: it pulls in terrace-config, a gRPC and
an HTTP server and a log formatter, which the libraries have no use for. The libraries it wires
together are documented in their crates; this README covers running it.

## Running

```text
TABULA_CONFIG=/etc/tabula/server.toml TABULA_SECRETS_DIR=/run/secrets tabula-server
```

Configuration is read through terrace-config with the prefix `TABULA_`: a TOML file, then the
environment (`TABULA_TASKS__LEASE=45s`), `_FILE` variables and a secrets directory whose file
names spell keys with `__` (`tasks__lease_token_key`). Every key is listed in
[`docs/config.md`](docs/config.md), with a commented example in
[`config.example.toml`](config.example.toml) and a JSON Schema in
[`docs/config.json`](docs/config.json). All three, and the configuration contract
[`docs/config.contract.json`](docs/config.contract.json), are generated from the types in
`src/lib.rs` by `cargo xtask config-docs`; CI fails when they are stale.

The image carries the contract at `/config/contract.json` and announces it with the
`dev.terrace.config.*` labels, so tooling such as the Helm chart can read the keys, variables
and secrets the image expects from the image itself.

Secrets, never in the TOML file: `database_url`, `tasks.lease_token_key` (32 bytes of base64,
the same on every replica), the key ring (`keys.keys.<id>`, or a mounted directory with
`keys.dir`), and optionally `ledger_key` and `requests.ticket_key`. Every replica needs the same
`requests.ticket_key`, or every replica none: a ticket is looked up by its digest, so one
minted by a replica with another key (or scheme) is unknown to the rest and answers 404.
The same goes for `ledger_key`: erasure-ledger digests made with another key match nothing
when the ledger is replayed after a backup restore, so those erasures are not reapplied.

Logs go to stdout, as JSON lines unless `telemetry.log_format = "plain"`; `telemetry.log_level`
takes `tracing` filter directives (default `info`). SIGTERM stops claims, drains
the engine's tasks and closes both servers.

## Who may call

- **Remote workers** authenticate with a JWT, in Kubernetes a projected ServiceAccount token
  with audience `auth.audience` (default `tabula`). `workers` maps each token's `sub` to the
  sections it may register and serve; a section has exactly one owner.
- **Host backends** call the request API with their own token and name the subject in the
  `tabula-subject` header (`tabula-tenant`, `tabula-region` optional). Only principals listed
  under `requests.hosts` are accepted. The host vouches for the subject, so list backends only,
  never a token a browser holds.

## Metrics

With `[metrics]` set, `GET /metrics` on `metrics.listen` (default `0.0.0.0:9090`) serves the
`tabula_*` series in the Prometheus text format, with histogram buckets, so
[`deploy/grafana/tabula.json`](../../deploy/grafana/tabula.json) can chart quantiles. The
endpoint has no authentication; keep it on the cluster network.

## Administration

`tabula-admin`, in the same image, runs operator commands against the job store with the
server's configuration: list, show, retry and cancel jobs, list the section catalog, place and
release legal holds, list and settle recipient notices, and migrate. It prints JSON lines and
never a subject id or free text. See [the runbook](../../docs/runbook.md) for when to use
which.

```text
kubectl exec deploy/tabula-server -- tabula-admin jobs list --kind erase --status failed
```

## Not included

No health endpoint yet: probe the ports with a TCP check. The image is built by
[`Dockerfile`](Dockerfile) and published with every release as `timschoenle/tabula-server` on
Docker Hub and `ghcr.io/timschoenle/tabula-server`, signed with cosign, with the configuration
contract attached to its digest as a signed OCI referrer. The Helm chart lives in
[TimSchoenle/helm-charts](https://github.com/TimSchoenle/helm-charts/tree/main/charts/tabula);
every release opens a pull request there that pins it to the new image.
