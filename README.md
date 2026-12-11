<!--
Generated from .github/templates/README.md.hbs. Edit that file, not this one.

CI renders it on every pull request and commits the result back to the branch. A push to `main`
whose README.md does not match its template fails the `readme` job in .github/workflows/docs.yml,
which is a required check.

The payload is collected by TimSchoenle/actions/actions/common/readme-variables, which reads
Cargo.toml and walks docs/. The tag the install snippets pin, the MSRV and the licence all
come from there, so the release pull request is the commit that corrects them.

Nothing in this comment may contain a mustache that is not a real reference.
-->

# tabula

A host-agnostic engine for GDPR data-subject requests: exports, erasures and restrictions.

[![Release](https://img.shields.io/github/v/release/TimSchoenle/tabula?sort=semver&filter=v*)](https://github.com/TimSchoenle/tabula/releases)
[![CI](https://img.shields.io/github/actions/workflow/status/TimSchoenle/tabula/ci.yml?branch=main&label=ci)](https://github.com/TimSchoenle/tabula/actions/workflows/ci.yml)
[![Coverage](https://codecov.io/gh/TimSchoenle/tabula/graph/badge.svg)](https://codecov.io/gh/TimSchoenle/tabula)
[![Licence](https://img.shields.io/github/license/TimSchoenle/tabula)](LICENSE)
[![MSRV](https://img.shields.io/badge/MSRV-1.100-blue)](Cargo.toml)

## What this is

A host-agnostic engine for GDPR data-subject requests: exports (Art. 15 and 20), erasures
(Art. 17), and the record of restrictions and objections (Art. 18 and 21). It knows no host
tables. A host describes its data as **sections**, and the engine plans, runs, retries, seals and
sweeps the work.

tabula was extracted from TankoVault's `crates/dsr`. Until the first release nothing here is
stable, and the crates are not published: depend on a git tag.

| Crate | Owns | I/O |
|---|---|---|
| `tabula-core` | types, the job and task state machine, the traits below, key validation | none |
| `tabula-store-pg` | `JobStore`, `ArtifactStore`, `TicketStore`, `RestrictionStore`, `AuditStore` over Postgres, schema `tabula` | Postgres |
| `tabula-blob` | `BlobStore`: filesystem; with features `s3`, `gcs`, `azure`, object storage | disk / HTTP |
| `tabula-runtime` | the worker (claims, leases, heartbeats, retries, shutdown) and the sweeper | via the traits |
| `tabula-archive` | encrypted ZIP64 volumes: assembling, sealing, opening, ranged opening | via the traits |
| `tabula-testkit` | test helpers for hosts: in-memory stores and the section conformance kit | memory |
| `tabula-http` | helpers for sections backed by processor APIs: status mapping, pagination, rate limits, erasure | via the host's client |
| `tabula-axum` | an axum router for a subject's requests (export, status, cancel, tickets, download) with its OpenAPI 3.1 document | HTTP |
| `tabula-proto` | the task API contract (`tabula.task.v1`): protobuf types and the tonic client and server, generated and committed | gRPC |
| `tabula-server` | the task API for remote workers (`tabula.task.v1`), with ServiceAccount and OIDC token checks and per-principal scopes | gRPC |
| `tabula-remote` | serving sections from another service: the worker that claims their tasks from `tabula-server`, and a local copy of restrictions | gRPC |
| `tabula-sql` | declarative sections over the host's own tables, and a check that every table holding subject data is covered | Postgres |

`crates/runtime/examples/minimal.rs` is a complete host in about 200 lines. Run it with
`TABULA_DATABASE_URL=… cargo run -p tabula-runtime --example minimal`.

## Integrating it into a host

### What a host implements

| Trait | Crate | What it is for |
|---|---|---|
| `Section` | core | One data area. `plan` splits a subject's rows into partitions, each costed in rows. `extract` writes one partition's rows to a `RowSink`, given an `ExtractContext` (subject, partition, `as_of`, job, attempt and a cancellation token). `timeout` optionally bounds each plan, extract, erase batch and verify call. A `SectionError` may carry `retry_after` (honoured up to `PgStoreConfig::retry_after_max`), and `SectionError::not_ready` defers the task without spending an attempt, until the job's deadline or `PgStoreConfig::max_defer`. `namespace` names the identifier the section keys its data by (an email address, a CRM id): every call then gets it in its context, from the job's `SubjectIdentifiers`, and a job without one fails at planning. `plan` gets a `PlanContext`. `describe` gives purpose, legal basis, retention and recipients for the export's README. `export_policy` and `erase_policy` declare what happens to the data. |
| `SectionEraser` | core | Erases one section for a subject in bounded batches, and verifies nothing is left; both get an `EraseContext`. `after` orders erasers whose data depends on another's. Register erasers with `SectionRegistry::with_erasers`. |
| `Finisher` | runtime | `assemble` turns a job's parts into deliverables, usually through `tabula_archive::assemble`, which writes sealed volumes. `deliver` tells the subject (the "delivery" step). |
| `Finalizer` | runtime | An erasure's last phase: the host's final writes (delete the account, write a ledger entry), in the store's transaction, together with `JobStore::complete_finalize`. |
| `ExternalFinalizer` | runtime | The same last phase when the host's data is not in the job store's database (another database, another service). `Worker::with_external_finalizer` runs the host's writes first and commits the job's success afterwards in a transaction of its own, so a failure or crash between the two runs the hook again: it must be idempotent per `ClaimedTask::job_id`. That transaction also clears the subject from the job store (`JobStore::forget_subject`). |
| `KeyProvider` | core | Wraps and unwraps the data keys under the host's key-encryption keys: one per volume, and one per export job that seals its extracted parts at rest (`Worker::with_part_keys`). `tabula_archive::AesKeyRing` is a ready implementation over base64 AES-256 keys with rotation, and `ReloadingKeyRing` loads one from a mounted Secret and picks up changes without a restart (see [Keys](#keys)). |
| `PurgeAudit` | runtime | Records each expired or purged deliverable the sweeper deletes. |
| `Clock` | core | Time, for tests. `tabula_runtime::SystemClock` is the real one. |

A host uses, but does not implement, `JobStore`, `ArtifactStore`, `TicketStore`,
`RestrictionStore` and `AuditStore` (`tabula_store_pg::PgJobStore` implements all five), and `BlobStore`
(`tabula_blob`). A `Placement` is optional: see [Blob stores and placement](#blob-stores-and-placement).

### Sections over the host's tables

Most sections are one table each. `tabula_sql::SqlSection` is that section described instead
of written: the table, the column holding the subject (or its identifier in a namespace), an
optional tenant column, the key that pages the rows, the exported columns, and whether erasure
deletes the rows or overwrites columns (which must include the subject column, so a replay
finds nothing). Plan pages the subject's rows by key, extract reads each page as JSON objects,
erase works in bounded batches and verify checks that nothing is left. Names are checked
identifiers and every value is a bound parameter; errors carry the SQLSTATE, never Postgres's
message, which can quote the subject's identifier.

`tabula_sql::Coverage` keeps the set of sections honest. It lists every table in the given
schemas with a column that marks subject data (`user_id`, `email`, ... by default) and reports
the ones with neither a section nor a recorded exemption, and exemptions for tables that are
gone. Run it in a test, so a migration that adds such a column cannot ship without a decision.

### Testing sections

`tabula_testkit::conformance` checks a host's sections against the contract the engine relies
on, from the host's own tests and against data seeded for a test subject. `check_export` plans
twice and expects the same partitions, then extracts every one. `check_erasure` erases until
`erase` returns 0, replays it (it must remove nothing and succeed), expects `verify_erased` to
answer `true`, and, for a section whose rows are deleted, expects an export afterwards to find
none. Both report an error message that contains the subject's id, so give the test subject an
id that cannot occur by chance.

`tabula_testkit::memory` runs the worker without Postgres or a bucket: `MemoryStore` implements
`JobStore`, `ArtifactStore`, `TicketStore`, `RestrictionStore` and `AuditStore` with the
Postgres store's semantics, and `MemoryBlobStore` implements `BlobStore`. Workers that share a queue share one
`Arc<MemoryStore>`. In a finalizer, `MemoryTx::on_commit` stands in for the host's own writes,
which run only if the transaction commits. The Postgres-only operator methods (listing, retry,
purge on request) have no in-memory version yet.

`tabula_testkit::stores` is the contract both stores are held to:
`job_store_conformance!(fresh_store)`, `restriction_store_conformance!(fresh_store)`,
`audit_store_conformance!(fresh_store)` and `blob_record_conformance!(fresh_store)` expand to one `#[tokio::test]` per check, for a store
backend of a host's own. `tabula_testkit::blobs` does the same for blob stores:
`blob_store_conformance!((fresh_blob_store, guard))` runs on `MemoryBlobStore`, `FsBlobStore` and
every `ObjectBlobStore` backend.

### Download tickets

A ticket is a short-lived, single-use bearer value for one download of one volume.
`TicketHasher::mint` generates one and stores only its digest; `TicketHasher::redeem` consumes it.
The digest is SHA-256 by default. `TicketScheme::hmac` keys it with a server-side secret, and a
hasher built as `TicketHasher::new(current, Some(previous))` keeps redeeming tickets minted
under the previous scheme, so keep the previous one for at least the longest ticket lifetime.

### Export encodings

Parts are stored as NDJSON. `ArchiveConfig::with_encoding` (or `encoding` in `ArchiveSettings`)
picks what the subject gets in the archive; the manifest names it:

- `Ndjson`, the default: the parts as stored, one JSON object per line (`.ndjson`).
- `Json`: one JSON array per part, one row per line, rows copied verbatim (`.json`).
- `Csv`: RFC 4180 with CRLF line ends and a header row (`.csv`). Each top-level key is a column,
  in the order keys first appear in the part; a string cell holds the string, `null` or a
  missing key an empty cell, and nested values their compact JSON. A row that is not a JSON
  object fails the export permanently. Cells are not escaped against spreadsheet formulas,
  since that would alter the subject's data; a cell that starts with `=`, `+`, `-` or `@` is
  written as it is.

Converting needs the size and digest of every entry before the manifest is written, so JSON
reads each part twice and CSV three times (once more for its columns). Assembly converts while
it compresses, so memory stays bounded.

### Delivery formats and channels

`ArchiveConfig::with_format` (or `format` in `ArchiveSettings`) picks how volumes are packaged,
recorded per artifact (`DeliveryFormat`, migration 0020):

- `Sealed`, the default: a ZIP64 archive sealed with chunked AES-256-GCM. Only the host can open
  it, so it streams every download through `open_volume`.
- `AesZip`: a ZIP whose entries are encrypted with AES-256 in the AE-2 scheme, under a random
  128-bit password per volume. 7-Zip opens it (checked in CI), as do other tools with AE-2
  support; the archive viewers built into operating systems may not, so tell subjects which tool
  to use. The password is wrapped by the `KeyProvider` like a data key and cleared when the
  artifact is purged. Entry names are numbered (`parts/part-00001.ndjson`), since AE-2 leaves
  names, sizes and the entry count readable; the manifest inside maps them to sections. ZipCrypto
  is never offered.

The host shows the password with `TicketStore::deliverable` and `tabula_archive::zip_password`,
ideally on a page apart from the download link and once, and never logs it.

`Delivery` serves a redeemed `DownloadGrant`. With `DeliveryChannel::HostStream` it streams every
volume. With `DeliveryChannel::PresignedRedirect { ttl }` (`DeliverySettings`, 5 minutes by
default, at most an hour) an AES ZIP becomes `Download::Redirect`: a presigned GET minted per
redemption, with `response-content-disposition` naming the download, for the host to answer with
`302`. `Delivery::new` refuses redirects over sealed volumes and over a placement that may put a
volume in a store that cannot presign (`Placement::candidates`). `Delivery::check_drain` refuses a
sweeper `drain` shorter than the redirect lifetime: the sweeper deletes a volume `drain` after its
last download, and the URL for that download must expire first, so raise `drain` to at least
`redirect_ttl` (the default 1 minute is below the default 5). Sealed volumes, and AES ZIPs in a
store that cannot presign, are still streamed. Azure's signer cannot bind the file name, so an
Azure redirect downloads under the key's name (`volume-001.zip`).

### Restrictions

`RestrictionStore` records which host-defined `Purpose`s a subject restricted or objected to.
The engine enforces nothing itself: the host decides what each purpose stops. The record is the
table `tabula.processing_restrictions`, so a processing site should **join it in the statement that
selects whom to process**, not ask the store once per subject:

```sql
… AND NOT EXISTS (SELECT 1 FROM tabula.processing_restrictions r
                  WHERE r.tenant_id = <tenant>::text AND r.purpose = $1
                    AND r.subject_ref = <subject>::text AND r.lifted_at IS NULL)
```

The partial index `(tenant_id, purpose, subject_ref) WHERE lifted_at IS NULL` serves exactly that
query. Writes take a `StoreTx` from `begin()`, so the host can commit its own record of the
request in the same transaction. `schedule_lift` and `lift_due` exist for Art. 18(3), which
requires telling the subject before a lift: schedule the lift, notify the subject, and run
`lift_due` periodically, a batch at a time until it returns fewer than it was allowed.

A service whose data lives elsewhere cannot join. It has three ways in, from cheapest to set up:

- `is_restricted(subject, purpose)` answers one subject with one indexed lookup;
  `restricted_subjects(tenant, purpose, after, limit)` lists a purpose's restricted subjects in
  pages of at most 10,000, ordered by id, for a batch job to exclude.
- `RestrictionFeed::restriction_changes(tenant, after, limit)` hands out every restriction
  changed since a `RestrictionCursor`, as it now stands, in commit order: a consumer that
  applies every page holds exactly the restrictions in force as of its last read. A page also
  says whether it held committed changes back behind a transaction still running; such a read
  has not reached the end. The cursor is text (`txn.seq`), so the consumer keeps it next to its
  copy.
- `RestrictionCache` keeps that copy in memory and answers `is_restricted` without a query. Call
  `refresh` on a timer, and also on a `restriction.changed` webhook for faster updates; a
  refresh applies what it read all at once. The cache refuses to answer
  (`RestrictionCacheError`) once its last complete refresh is older than the `max_age` it was
  given, and for a tenant it does not copy, so a service that lost the store fails visibly
  instead of answering from an old copy; treating a refusal as restricted is the safe reading.

### Legal holds

Art. 17(3) lets a controller keep data an erasure would remove: a statutory retention period,
a pending legal claim, and the other grounds `HoldBasis` names. `LegalHoldStore` records the
controller's decision as a `LegalHold` on a subject, for every section or for named ones, until
it is released or its `until` passes. Placing and releasing take a `StoreTx` from
`begin_holds()`, like restrictions, and both land in the audit trail without the reason or the
host's reference.

A worker given the store (`Worker::with_legal_holds`; `tabula-server` always is) checks it when
it plans an erasure:

- A hold on every section fails the erasure permanently, before anything is erased, with an
  error naming the hold.
- A hold on some sections leaves them in place, along with every section whose eraser runs
  `after` one of them (it would remove or orphan what the hold keeps), and erases the rest.
  The sections left are the job's `Exemption`s (`exemptions(job)`), each naming its hold and
  ground, and each is a `section.exempted` event in the job's trail; they are not verified.
- A held section with `ErasePolicy::Cascade` fails the erasure: the cascade would remove it
  with its parent. Hold the parent, or every section.

A hold placed after an erasure was planned does not change it. Holds keep their subject after
the erasure, since they are the record of why data was kept; the engine never deletes them.

### Rectification and recipient notices

The host corrects a subject's data itself (Art. 16), usually with one update in its own system,
and records the correction with `RectificationStore::record_rectification`: the subject, the
sections corrected and a note on what changed (describe the change, not the data). A subject can
see its rectifications (`rectifications_for`). Erasing the subject deletes them
(`forget_subject`).

Art. 19 requires telling every recipient the data was disclosed to about a rectification, an
erasure or a restriction, unless that is impossible or would take disproportionate effort. The
host names those recipients (`RecipientId`, its own names, such as `crm` or `billing_partner`)
with `require_notices(cause, recipients)`, where the cause is a `NoticeCause`: a rectification,
an erasure job or a restriction. Each recipient is owed one `Notice` per cause; asking again
returns the notice already owed. The host then settles each notice with `settle_notice`, as
`Notified`, `Impossible` or `DisproportionateEffort` (the last two need a note on why).
`pending_notices(tenant, after, limit)` pages through the notices still open.

Writes take a `StoreTx` from `begin_notices()`, so a correction and its record commit together.
`rectification.recorded` and `notice.required` are published as events. An endpoint filter
selects event kinds and tenants, not recipients: every endpoint filtered to `notice.required`
receives every recipient's notices, so deliver them to a receiver of the host's that routes each
by its `recipient`, not to the recipients directly. Notices and events name the recipient and
the cause, never the subject; an erasure's notices are in its job's trail too.

### Subject identifiers and the erasure ledger

A job carries the identifiers the host already knows (`NewJob::identifiers`). For the rest,
`Worker::with_resolver` takes a `SubjectResolver`: at planning, when a section's `namespace` has
no identifier on the job, the worker asks the resolver for the missing ones and records what it
returns on the job, so every later task sees the same identifiers. A resolver error fails the plan
as the error says (retried or permanent); a namespace still missing afterwards fails it for good.

`Worker::with_erasure_ledger(key)` records every finished erasure in `tabula.erasure_ledger`, in
the finalize transaction: the subject's tenant and an HMAC-SHA256 digest of the subject under the
host's `LedgerKey` (32 bytes or more), never the subject itself. A database restore rolls that
table back, so `tabula_runtime::LedgerKeeper` copies it into the blob store
(`ledger/<tenant>/<yyyy-mm>/<digest>.json`, which backups of the database do not include) and
sweeps both copies after their retention. After a restore, `reapply_erasures` compares the
digests of the subjects the host holds (every account id, say) with the blob copy and queues an
erasure for each match. A run while that erasure is queued or running queues nothing new; a run
after it finished queues it again, so run it once per restore. Keep the `LedgerKey` outside the
database: without it the digests match nobody.

### Deadlines

`statutory_deadline(received)` is one month after the request (Art. 12(3)), clamped to the end
of a shorter month; set it as `NewJob::deadline`. `JobStore::extend_deadline` extends it once, by
at most two further months, with a reason for the subject, while the job is open and before the
deadline passes; `ExtendOutcome` says which rule refused it. The job keeps the original deadline
and the reason (`JobRecord::extension`). `JobStore::due_jobs(before, limit)` lists open jobs due
before a time, soonest first, for a host that warns before a deadline is missed.

### Audit trail

The store keeps an audit trail of every request (`AuditStore`), written in the transaction of
each change it records: the job created and each status change, a deadline extended, each part
recorded, each partition erased and section verified, a task failing for good, each volume
written, downloaded and purged, and each restriction put in force, upgraded to an objection,
scheduled to lift or lifted (`restriction_audit(id)`; these carry no job). Postgres writes it with
triggers (`tabula.job_events`, migrations 0024 and 0026), so no write path skips it. Events
hold section names, purposes, counts, times and ids, never a subject identifier or row data, and
outlive the job's data: `AuditStore::job_audit(job)` still answers after the export is purged or
the subject erased. Error texts are the sections' own `SectionError` messages, which must not
hold subject data either. The trail starts with migration 0024 (0026 for restrictions); earlier
changes are not backfilled. `sweep_audit(cutoff)` deletes events recorded before a time; the
host decides how long it keeps evidence.

`tabula_archive::audit_report(job, &events, now, &key)` renders a job's trail as one JSON
document and signs it with Ed25519 (`ReportKey`, from a 32-byte seed; `ReportKeySettings` reads
one from configuration). The signature covers the body's exact bytes, so whoever receives a
report checks it against the published public key (`ReportKey::public_key`) with
`verify_report` or any Ed25519 tool.

### Job events and webhooks

The audit trail doubles as an outbox. `EventKind` names what a receiver hears about:
`job.created`, `job.ready` (an export's volumes can be downloaded), `job.failed`,
`erasure.completed`, `restriction.changed` (which names the restriction and its purpose,
never the subject), `rectification.recorded` and `notice.required` (see above). `tabula_http::WebhookDispatcher` reads the trail through `EventOutbox` and
posts each event to every endpoint that wants it, signed as
[Standard Webhooks](https://www.standardwebhooks.com/) do (`webhook-id`, `webhook-timestamp`,
`webhook-signature: v1,<HMAC-SHA256>` with a `whsec_` secret per endpoint). Each endpoint keeps
its own cursor in the store, and up to `WebhookPolicy::concurrency` endpoints (4 by default) are
served at once, so one slow or failing receiver does not hold back another. A failed
delivery is retried with exponential backoff (`WebhookPolicy`: 8 attempts from 30 seconds up to
6 hours by default) while newer events keep flowing, and then given up on and kept for the
operator. Delivery is at least once: a receiver deduplicates on `webhook-id`. Every replica may
run a dispatcher; an endpoint is served by one replica at a time, and Postgres wakes the
dispatcher with `LISTEN tabula_events` instead of polling. A new endpoint starts at the events
recorded after it first runs, except that on Postgres it may also get events committed just
before, while an older transaction was still running; deduplicating on `webhook-id` covers
both. `WebhookSettings` (`serde` feature) builds
the dispatcher from configuration.

### Tenants

A `SubjectRef` is a tenant and an id: `SubjectRef::new(id)` uses the default tenant,
`SubjectRef::in_tenant(tenant, id)` names one. Every table carries `tenant_id`, and everything
keyed by subject matches tenant and id together, so the same id in two tenants is two subjects.
A single-tenant host never names a tenant. Workers serve every tenant; a job without a subject
belongs to the default one. Host SQL against `tabula.*` filters on `tenant_id` as well.

### Migrations

`tabula_store_pg::migrate(&pool)` creates schema `tabula` and keeps its history in
`tabula._sqlx_migrations`, apart from the host's own. Run it from the host's migration step,
**before** any host migration that refers to `tabula` (a `GRANT USAGE ON SCHEMA tabula`, say): it
is what creates the schema, so on a fresh database such a host migration fails if it runs first.
A host that must not compile
`tabula-store-pg`'s checked queries (a tool binary, say) can embed the same directory with
`sqlx::migrate!` and the same schema and table name.

A host that runs migrations with Flyway, Liquibase or Atlas exports them instead:
`tabula_store_pg::export_migrations(dir, format)`, or
`cargo run -p tabula-store-pg --example export_migrations -- flyway <dir>`, writes the SQL files
and a `SHA384SUMS`. Use one way per database: the two keep separate histories. See
[docs/operations.md](docs/operations.md#migrations).

### Keys

A `KeyProvider` wraps every data key. `ReloadingKeyRing::open(KeyRingDir::new(path))` reads a
ring from a directory, one base64 AES-256 key per file named by its id and a file `current`
naming the key that wraps, which is the layout of a mounted Kubernetes Secret.
`ReloadingKeyRing::watch` reloads it on an interval: a changed Secret takes effect without a
restart, and a reload that fails keeps the ring in use and counts
`tabula_key_ring_reloads_total{outcome="failed"}`. Rotate in two steps, add the key and then make
it current once every process has it, as [docs/operations.md](docs/operations.md#rotating)
describes.

### Worker profiles

A `WorkerProfile` is what one process claims: task classes, concurrency, the largest partition
cost it takes, and its lease. `RuntimeConfig` names the light and heavy extract classes and the
cost that separates them. Typical splits:

- **One process:** claims the control class (plan, assemble, verify, deliver, finalize), light and
  heavy. The control class runs engine work and the host's `Finisher` and finalizer, never a
  section: plans, extracts, erase batches and erasure checks are tasks in the section's class.
- **Scaled:** small workers take control and light work; a few large ones take heavy partitions
  with a high `max_task_cost`. Every class must be claimed by some process, or its tasks wait
  forever.
- **Per section:** a section whose `Section::task_class` names a class (one that calls a
  rate-limited API, say) runs only on workers that claim it: its plan and erasure check (cost 1),
  its extracts and its erase batches. An export's plan only fans out one `section_plan` task per exported section,
  so each section plans on its own workers, in parallel with the others. Each such class needs a
  process that claims it too, or that section's tasks wait like any unclaimed class.

`PgStoreConfig::max_in_flight_per_job` stops one large job from taking every slot.

### Blob backends

- `FsBlobStore::new(root)` writes atomically and refuses symlinks and paths outside the root. The
  root must belong to the engine alone. A reader that must not write (an API serving downloads)
  uses `open_read_only`.
- `ObjectBlobStore` (feature `object`) works over any `object_store` client: `ObjectBlobStore::s3`
  (feature `s3`, any S3-compatible bucket), `::gcs` (feature `gcs`) and `::azure` (feature
  `azure`), or `ObjectBlobStore::new` around a client the host builds (`tabula_blob::object_store`
  re-exports the crate). It uses one put for small blobs and a multipart upload above 8 MiB,
  aborted on failure or cancellation, ranged gets bound to the object's revision, paginated
  listing and batched deletes. On S3, give the bucket an `AbortIncompleteMultipartUpload`
  lifecycle rule as the backstop for an abort that itself failed. On Azure, an aborted upload
  cannot delete the blocks it already sent: Azure discards uncommitted blocks after seven days,
  so subject data from a failed large write can stay in the account that long. Each takes an
  optional key prefix, so one bucket can hold several stores; prefixes in one bucket must not
  nest (`a` and `a/b`), or one store sees and sweeps the other's blobs.
- A store can offer capabilities beyond the contract. `BlobStore::presigner` returns the
  `PresignGet` capability, a short-lived signed GET URL, when the store has one: the S3 and
  Azure stores do, and the GCS store when given a service account key. The URL is a bearer
  credential and comes as a `SecretString`. It cannot be made single-use, so mint one per
  authorised download and keep its lifetime to minutes. `PresignOptions::with_download_name`
  binds the file name the response offers (S3 and GCS; Azure signs without it).
- The conformance suite (`tabula_testkit::blobs`) runs on `MemoryBlobStore`, `FsBlobStore` and
  `ObjectBlobStore` over `object_store`'s in-memory client in `crates/blob/tests/stores.rs`, and
  on S3 against a RustFS container in `conformance.rs`. GCS and Azure have not been run through
  it yet. Run a new backend through it.

### Blob stores and placement

A worker and a sweeper take one blob store (any `Arc` of a `BlobStore`) or several as
`BlobStores`: stores under stable `StoreId`s, and a `Placement` that picks the store for each new
blob from its `BlobClass` (`Part` for extracted rows, `Deliverable` for volumes) and its job.
`Single` sends everything to one store, `ByClass` picks a policy per class (tiers: parts on
local disk, volumes in a bucket), and `Shards` spreads jobs over several stores by weighted
rendezvous hashing of the job id, so a job's blobs stay together, adding a store moves only new
jobs to it, and weight 0 drains a store. `Residency` keeps a job's blobs in the stores of its
`Region`, the tag the host sets as `NewJob::region` (migration 0022): a job of a region the policy
does not list fails permanently (`Unplaceable`) instead of landing elsewhere, so check the tag
with `BlobStores::accepts` before creating the job, and tag jobs only once every worker runs a
release that reads it. They compose (`Residency` over `ByClass` over `Shards`), and
`PlacementSettings` (`serde` feature) builds that composition from configuration; a host can
also write its own. A busy object store gets `KeyFanout` (`fanout = true` on its
`BlobStoreSettings`), which stores each job's keys under a two-hex-digit hashed prefix to spread
per-prefix request limits; recorded keys are unchanged, so turn it on only for an empty store.
The store is recorded with every part and
artifact (`store` columns, migration 0018) and on the download grant, and every read, sweep and
purge goes to the recorded store, so changing the policy or adding a store never strands a blob.
Keep a store configured while it still holds blobs; one that is gone fails those reads with
`BlobError::UnknownStore`. Stores must not overlap (the same bucket and prefix under two ids):
each would treat the other's blobs as orphans. Workers of a release before stores were named
read every part from their one store, so drain them before enabling a policy that places parts
anywhere but `default`. A job's blob sweeps and the orphan pass visit every store. Rows from
before stores were named are in the store `default`, which `BlobStores::single` uses.

A `Finisher` gets the `BlobStores`: it reads each part from `blobs.get(&part.record.store)` and
writes volumes where `blobs.place` puts a `Deliverable`, recording that store on each
`NewArtifact`; `tabula_archive::assemble` does both. To serve a volume, pass the grant to
`Delivery::open`, or `blobs.get(&grant.store)` to `open_volume` for a sealed one.

### Processor APIs

Data a third-party processor holds (payment, email, CRM, support desk) is exported and erased
through its API with `tabula-http`. The host wraps its own HTTP client as a `Transport` (feature
`reqwest` adds `ReqwestTransport` for a `reqwest::Client` with redirects off), builds an
`ApiClient` per processor from `ApiSettings` (base URL, timeout, body limit, rate, retries), and
calls `Paginator::run` inside `Section::extract`. Every URL the API returns is pinned to the base
URL's origin, and errors name the method and path template only. A section whose processor
erases the data declares `ErasePolicy::Processor { name }`, registers an `ApiEraser` (a
synchronous delete, a delete by query, or an asynchronous erasure job whose erase task is
deferred until the processor reports it done), and the export README names the processor. See
[crates/http/README.md](crates/http/README.md).

### Request API

`tabula-axum` is an axum router for the subject's side of an export, for a host that does not
want to write those handlers itself: `POST /exports` requests one (or returns the export in
progress), `GET /requests` lists the caller's requests, `GET /requests/{job}` follows one of
them with the volumes still downloadable, `DELETE /requests/{job}` cancels an export (or purges
the volumes of one that succeeded), `POST
/requests/{job}/volumes/{volume}/tickets` mints a ticket, and `GET /downloads/{ticket}` redeems
it through `Delivery`, streaming the volume (one `Range` resumes it, with RFC 9530 digest
headers) or redirecting to a presigned URL. The host nests the
router under its own prefix, runs the server, and authenticates callers with its own
`Authenticate`, which maps a request's head to the subject (and region) it acts for; the router
checks every job against that subject and answers another subject's job as not found. An
optional `Authorize` can refuse an operation with the host's own answer (step-up, a feature
that is off, a ticket whose subject was suspended after it was minted, once it asks about downloads), and an optional `Audit` hears of every change. Errors
are RFC 9457 problem details that name no subject. `GET /openapi.json` (or
`RequestApi::openapi()`) is the OpenAPI 3.1 description, derived from the handlers. Erasures are
not requested here: they are created in the host's own transaction that freezes the subject. See
[crates/axum/README.md](crates/axum/README.md).

### Remote workers

A section can live in another service, in any language, and still run under the engine's
leases, retries and deferrals. `tabula-server`'s `TaskApi` serves the task API
(`tabula.task.v1`, see `proto/`): a service registers its sections (`RegisterSection`, stored in
the `SectionCatalog` with a version that must rise when a policy changes), claims their tasks
under the class `svc.<name>` with a long poll, streams an extract's rows in batches, and
settles. Callers authenticate with a JWT: a projected Kubernetes ServiceAccount token with
audience `tabula`, checked against the cluster issuer's keys (`JwtAuthenticator`), with a
`TokenReview` fallback; each principal's `Scope` names the sections it owns. The server seals
the rows with the job's part key, so services never hold keys. See
[crates/server/README.md](crates/server/README.md).

The `tabula-server` binary in [apps/server/](apps/server/README.md) runs all of it from one
configuration: the task API, an engine that rebuilds its workers from the section catalog
(remote sections become proxies in `svc.<name>`, a section whose service neither claims nor
registers for `engine.gone_after` is marked gone and its jobs fail or skip it), the sweeper, and
optionally the request API for host backends. Replicas share only Postgres and the blob stores.

A Rust service serves its sections with `tabula-remote`: the same `Section` and
`SectionEraser` it would compile into an embedded host, wrapped in a `RemoteSection` with a
version and run by `RemoteWorker`, which registers them, claims their tasks, streams rows in
batches and settles. `Restrictions` keeps a local copy of the restrictions the service may
watch. See [crates/remote/README.md](crates/remote/README.md).

### Configuration

Every settings type deserializes with feature `serde` and implements terrace-describe's
`Describe` with feature `describe`, so a host's own configuration root can nest them and
[terrace-config](https://github.com/TimSchoenle/terrace-config) loads and documents them with the
host's keys. tabula never depends on terrace-config itself.

| Type | Crate | Notes |
|---|---|---|
| `WorkerProfile` | core | Classes, concurrency, largest task cost, lease. |
| `RuntimeConfig` | runtime | The light and heavy class are required; every timing has a default. |
| `SweeperConfig` | runtime | `interval` and `orphan_grace` are required. |
| `PgStoreConfig` | store-pg | Every field has a default. |
| `BlobStoreSettings` | blob | One store: `backend` plus its section (`root`, `s3`, `gcs`, `azure`); `open` builds it. |
| `ArchiveSettings` | archive | Volume prefix, size cap, compression level, parts compressed at once and their memory ceiling, entry encoding (`ndjson`, `json`, `csv`); `into_config` takes the part size. |
| `Terms` | archive | Volume lifetime and download count. |
| `KeyRingSettings` | archive | A mounted key directory, or inline keys with `current`. |
| `ReportKeySettings` | archive | The id and Ed25519 seed audit reports are signed with. |
| `ApiSettings` | http | A processor API: base URL, timeout, body limit, rate, retries. |
| `WebhookSettings` | http | Webhook endpoints by id (URL, secret, event kinds, tenant), attempts, backoff, timeout, batch, poll, concurrency; `build` makes the dispatcher. |

Durations are written `30s`, `15m`, `7d` or `1h30m` (terrace-scalars). Every type refuses unknown
keys. Secrets (S3 and Azure keys, a GCS service account, inline key-encryption keys, webhook secrets) are marked
secret in the schema, so terrace-config takes them from the secrets directory or `_FILE` variables,
and none of them is ever serialized back. Nothing validates on deserialization alone: call each
type's `validate` (or `open`, `into_config`, `load`) once the configuration is loaded, which also
checks rules across fields, such as `RuntimeConfig::blob_sweep_delay` against the worker's lease.
Several blob stores are the host's to name: a map from `StoreId` to `BlobStoreSettings`, opened
into `BlobStores`. [examples/terrace](examples/terrace) loads all of it and renders the schema;
an application must pin terrace-config to a release on the same `terrace-describe` tag as tabula.

## Further reading

- [docs/format.md](docs/format.md): the byte layout of volumes, parts, wrapped keys and the
  manifest.
- [docs/threat-model.md](docs/threat-model.md): what the engine protects, against whom, and what
  it leaves to the host.
- [docs/operations.md](docs/operations.md): key rotation, migrations with external tools,
  upgrades, and data an older release left behind.
- [docs/runbook.md](docs/runbook.md): what to do when a job fails or stalls, a section goes
  away, keys or webhooks fail, and after a restore; `tabula-admin` and the Grafana dashboard.
- [docs/stability.md](docs/stability.md): what a minor release may change, the task API
  freeze, supported upgrade paths and downgrades.

## Contributing

Issues and pull requests are welcome. [CONTRIBUTING.md](CONTRIBUTING.md) covers the commit
convention and the checks CI runs. This README is generated from
`.github/templates/README.md.hbs`; an edit to the output is overwritten by CI.

## Security

Do not open a public issue for a vulnerability. [SECURITY.md](SECURITY.md) has the reporting
instructions and the supported versions.

## Licence

`MIT`. See [LICENSE](LICENSE) for the terms.
