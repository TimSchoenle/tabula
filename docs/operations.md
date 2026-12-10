# Operations

Running tabula in production: keys, migrations, releases and the data an older release left
behind.

## Key-encryption keys

### From a mounted Secret

`ReloadingKeyRing::open(KeyRingDir::new(path))` reads a directory with one file per key, named by
the key's id (ASCII letters, digits, `.`, `_`, `-`, at most 64) and holding 32 random bytes in
standard base64, plus a file `current` naming the key that wraps new data keys. That is the
layout of a Kubernetes Secret mounted as a volume:

```yaml
apiVersion: v1
kind: Secret
metadata:
  name: tabula-keys
stringData:
  current: "2026-12"
  "2026-12": "<base64 of 32 random bytes>"   # openssl rand -base64 32
  "2026-06": "<the previous key>"
```

Mount it read-only and spawn the watch next to the worker:

```rust,ignore
let keys = Arc::new(ReloadingKeyRing::open(KeyRingDir::new("/etc/tabula/keys"))?);
tokio::spawn(Arc::clone(&keys).watch(Duration::from_secs(30), shutdown.cancelled_owned()));
let worker = Worker::new(store, blobs, registry, profile, clock, config).with_part_keys(keys.clone());
```

The first load must succeed, so a process never starts without keys. Later loads that fail (a
half-written update, a `current` that names no key) keep the ring in use, log a warning and count
`tabula_key_ring_reloads_total{outcome="failed"}`; alert on that series. Kubernetes publishes a
new version of the Secret by swapping the mount's `..data` link, and the ring reads through that
link, so one load never mixes two versions. Files whose names start with `.` and directories are
ignored. `AesKeyRing::from_base64` builds the same ring from keys the host reads elsewhere.

### Rotating

Every process that unwraps (workers, and the API if it serves downloads) must hold a key before
any process wraps with it:

1. Add the new key to the Secret, leaving `current` as it is.
2. Wait until every process has reloaded: the kubelet's sync period (about a minute by default)
   plus the watch interval. The `changed` count of `tabula_key_ring_reloads_total` rises on each.
3. Point `current` at the new key. New volumes and jobs are wrapped with it; existing ones keep
   opening with the key that wrapped them.
4. Remove the old key only when nothing it wrapped is still stored: after the longest volume
   retention, and once no job planned before step 3 is still open. A data key whose KEK is gone
   cannot be unwrapped by anyone.

Rotation is no remedy for a leaked KEK: whoever has it and copies of the database and the blobs
can open everything it wrapped, and nothing the host does afterwards revokes that. Rotate so new
data is safe, and treat what the old key protected as exposed.

## Migrations

### With `migrate`

`tabula_store_pg::migrate(&pool)` applies the migrations and records them in
`tabula._sqlx_migrations`. Run it before host migrations that refer to schema `tabula`.

### With an external tool

Hosts that run migrations with Flyway, Liquibase or Atlas export the SQL instead:

```sh
cargo run -p tabula-store-pg --example export_migrations -- flyway   db/tabula
cargo run -p tabula-store-pg --example export_migrations -- liquibase db/tabula
cargo run -p tabula-store-pg --example export_migrations -- plain    db/tabula
```

or call `tabula_store_pg::export_migrations(dir, format)` from a build step. Every export writes
`SHA384SUMS` (`sha384sum --check` reads it). The plain and Flyway files are byte for byte the SQL
`migrate` runs, so their SHA-384 is the checksum sqlx records.

- Flyway gets `V<n>__<name>.sql`, and a `.sql.conf` with `executeInTransaction=false` for each
  migration that builds an index `CONCURRENTLY`. Run Flyway with
  `flyway.postgresql.transactional.lock=false`: its default PostgreSQL lock is held in a
  transaction that `CREATE INDEX CONCURRENTLY` waits for, so the migration never finishes.
- Liquibase gets one formatted-SQL changelog, `tabula.changelog.sql`, with changesets
  `tabula:<n>`, `splitStatements:false`, and `runInTransaction:false` where needed. Include it
  from the host's master changelog.
- Plain is `NNNN_<name>.sql`, for tools with their own conventions (Atlas computes its own
  `atlas.sum`).

Use one way per database. `migrate` and the external tool keep separate histories, and neither
sees what the other applied. To move a database from `migrate` to a tool, set the tool's
baseline to the highest version in `tabula._sqlx_migrations`. Export again on every upgrade:
released migrations never change (a test pins their checksums), new ones are appended. The
schema name is fixed: `tabula`.

The exported SQL is tested to build the same schema as `migrate` when run in order, one script
per migration (`crates/store-pg/tests/export.rs`). The Flyway and Liquibase wrappers (file names,
`.conf` files, changeset attributes) have not been run against those tools in CI.

## Upgrading

[stability.md](stability.md#upgrades) says which upgrades are supported and in what order to
roll one out. A release may add migrations and change what workers write. Where a feature changes what a
reader must understand, the README says to drain the old workers before turning it on: placing
parts outside the `default` store is one such case, and tagging jobs with a `region` (which an
older worker ignores, placing the job by its own policy) is another. Run `migrate` (or the exported migrations)
before starting workers of the new release.

Releases whose migrations need more than that:

- Migrations 0026 to 0030 (restriction feed): stop webhook dispatchers of the previous release
  before running them. From 0026 on, restriction changes write events without a job, which an
  older dispatcher cannot read: it stops at the first one and delivers nothing after it. The new
  dispatcher resumes each endpoint from its stored cursor. Restriction writers of the previous
  release keep working throughout; a lift or objection one of them writes is recorded in the
  restriction's trail at the time of its previous change, so stop them too where those times
  matter. 0027 fills existing restrictions in batches outside a transaction, and 0029/0030
  build their indexes `CONCURRENTLY` (see the Flyway note above).
- Migrations 0032 and 0033 (legal holds): the new release writes audit actions an older reader
  does not know (`section.exempted`, `hold.placed`, `hold.released`), so an older webhook
  dispatcher stops at the first one, as above. Stop the previous release's dispatchers before a
  worker of the new release plans an erasure or a hold is placed. Older workers never read
  holds and plan an erase task for every section, so drain them (below) before the first hold
  is placed: a hold placed while one of them can still claim an erasure does not protect its
  data. The migrations themselves write no events.
- Migrations 0034 and 0035 (rectifications and notices): the same for `rectification.recorded`,
  `notice.required` and `notice.settled`. Stop the previous release's dispatchers before the
  host records a rectification or asks for a notice through the new release. Older workers'
  erasures do not delete a subject's rectifications when they finish, so drain them (below)
  before the first rectification is recorded.
- Migration 0036 (job retention) builds its index `CONCURRENTLY` (see the Flyway note above)
  and changes nothing else; job pruning stays off until `job_retention` is set.

To drain: stop the old workers' claims (scale them to zero or stop their claim loop), wait for
their leases to expire or their tasks to settle, then start the new release. Running tasks of a
stopped worker are reclaimed after their lease and retried, so draining is about mixed readers,
not lost work.

## Blob placement

`PlacementSettings` reads a policy from configuration and `validate` checks it against the
configured store ids:

```toml
[storage.placement]
stores = { default = 1 }            # jobs without a region, every class

[storage.placement.regions.eu]
stores = { eu-a = 1, eu-b = 2 }     # sharded by job, eu-b takes two thirds
part = { stores = { eu-local = 1 } } # parts on fast disk, volumes in the buckets
```

To drain a store, set its weight to 0 and keep it configured until the sweeper has removed what
it holds. To add a region, configure its stores and placement and roll out every worker before
the host tags any job with it. A job of a region missing from the policy fails permanently when
it first writes a blob; `BlobStores::accepts` rejects the tag before the job is created.

`fanout = true` on an object store spreads its keys over 256 hashed prefixes (`3f/jobs/...`).
The prefix comes from the key itself, not from a recorded column, so switching it on or off on a
store that holds blobs hides them. Give the fanned-out store a new id over a new prefix, route
new blobs to it, and keep the old one configured until it is empty.

## Job retention

Finished jobs stay in the store until the host removes them. Set the sweeper's `job_retention`
(`SweeperConfig::with_job_retention`, or `sweeper.job_retention` in tabula-server) to delete
each job that long after it ended, with its tasks, parts, artifacts and tickets. A job is only
deleted once both of its blob sweeps ran, every volume it delivered was purged and no delivery
is still pending, so a job whose volumes can still be downloaded or delivered is never deleted,
whatever its age. A failed erasure is never deleted either: its subject stays frozen until an
operator retries it, so retry or settle failed erasures rather than wait for retention. Its audit events stay: they have no foreign key to the job, and
[the audit trail](#audit-trail) has its own retention.

What goes with the job: its status, error text, subject reference and identifiers, and the
record that an erasure left sections in place for a legal hold. `JobStore::job`, the job
listings and `tabula-admin jobs show` no longer find it, and a request for the same subject
starts a new job. Pick a retention no shorter than the host needs to answer questions about a
request from the job row itself; the audit trail and the erasure ledger cover what has to
outlive it. The audit trail and a legal hold's row can still tie a pruned request to its
person (see the [threat model](threat-model.md#linking-a-person-to-a-request)), so sweep the
audit trail on its own schedule.

## Audit trail

The audit trail grows by a handful of rows per part and volume and is never pruned by the
engine. Call `AuditStore::sweep_audit(now - retention)` on a schedule, with the retention the
host's record-keeping requires. Webhook delivery also reads events until they are delivered or
given up on, so see [Webhooks](#webhooks) before picking the retention.

Generate the report signing seed once (`openssl rand -base64 32`), keep it in the secret store
next to the key-encryption keys, and publish the public key (`ReportKey::public_key`) with its
id where recipients of reports can find it. To rotate, sign with a new id and keep publishing
the old public key for as long as reports signed with it may be checked.

## Webhooks

Run `WebhookDispatcher::run` on every replica that should deliver; each endpoint is served by
one replica at a time and moves on when that replica stops. Generate a secret per endpoint
(`echo "whsec_$(openssl rand -base64 32)"`) and give the same value to the receiver. Watch
`tabula_webhook_deliveries_total{endpoint, outcome}`: `given_up` counts deliveries whose last
attempt failed, whether the receiver was down or kept refusing them (a 401 from a wrong secret
counts too). Given-up deliveries stay in `tabula.event_retries` with their last error, which
says which. Removing an endpoint from configuration leaves its cursor behind; delete
its `tabula.event_cursors` row (retries go with it) when it will not come back. Sweeping the
audit trail also drops undelivered events older than the cutoff, with their pending retries. An
event is first sent when the dispatcher reaches it, which a backlog or an outage of the
dispatchers delays, and then retried for up to the retry window (about 2 hours by default). Keep
the retention longer than the longest such delay plus the retry window, and before a sweep check
that no pending retry (`retry_at` not null) and no cursor lags behind the cutoff.

## Legacy data

Data written by tabula's predecessor stays readable until it expires. Nothing has to be
converted.

| Left behind | What tabula does |
|---|---|
| Volumes without the `TBLV` header (format 0) | `open_volume` and `open_volume_range` recognise them by size and open them, whole and by range, until their retention deletes them. |
| Extract parts in plaintext, from jobs planned before part sealing | Assembly reads them; such a job has no part key, and its new parts stay plaintext too. |
| Tickets minted with plain SHA-256 digests | Redeemable as before. When moving to `TicketScheme::hmac`, keep SHA-256 as the previous scheme (`TicketHasher::new(hmac, Some(TicketScheme::Sha256))`) for the longest ticket lifetime. |
| Rows without a store | Belong to the store `default`. |
| Rows without a tenant | Belong to the default tenant. |

Moving a host from the predecessor onto tabula (for TankoVault: from `crates/dsr`):

1. Drain the predecessor's worker. No task may run while its schema changes.
2. Back up the database.
3. Run the host's adoption migration: rename the schema to `tabula`, record tabula's migrations
   as applied up to the version that matches, and let `migrate` apply the rest. The adoption
   migration belongs to the host, because only it knows which of its migrations ran.
4. Update host SQL that refers to the old schema, and filter it by `tenant_id`.
5. Start workers of the new release with the same key ring: volumes and parts already stored
   were wrapped under those keys.

Rehearse it on a copy of production first.
