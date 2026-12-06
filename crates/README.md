# The data-subject-request engine (`crates/dsr`)

A host-agnostic engine for GDPR data-subject requests: exports (Art. 15 and 20), erasures
(Art. 17), and the record of restrictions and objections (Art. 18 and 21). It knows no host
tables. A host describes its data as **sections**, and the engine plans, runs, retries, seals and
sweeps the work.

It lives in this repository, but it is built to be lifted out unchanged. `xtask repo-lint`'s
`dsr-engine-boundary` rule fails if any crate under `crates/dsr` reaches a host crate, directly or
through anything else, dev-dependencies included.

| Crate | Owns | I/O |
|---|---|---|
| `dsr-core` | types, the job and task state machine, the traits below, key validation | none |
| `dsr-store-pg` | `JobStore`, `ArtifactStore`, `RestrictionStore` over Postgres, schema `dsr` | Postgres |
| `dsr-blob` | `BlobStore`: filesystem; with feature `s3`, any S3-compatible bucket | disk / HTTP |
| `dsr-runtime` | the worker (claims, leases, heartbeats, retries, shutdown) and the sweeper | via the traits |
| `dsr-archive` | encrypted ZIP64 volumes: assembling, sealing, opening, ranged opening | via the traits |

`crates/runtime/examples/minimal.rs` is a complete host in about 200 lines. Run it with
`DSR_DATABASE_URL=… cargo run -p dsr-runtime --example minimal`.

## Integrating it into a host

### What a host implements

| Trait | Crate | What it is for |
|---|---|---|
| `Section` | core | One data area. `plan` splits a subject's rows into partitions, each costed in rows. `extract` writes one partition's rows to a `RowSink`. `describe` gives purpose, legal basis, retention and recipients for the export's README. `export_policy` and `erase_policy` declare what happens to the data. |
| `SectionEraser` | core | Erases one section for a subject in bounded batches, and verifies nothing is left. `after` orders erasers whose data depends on another's. Register erasers with `SectionRegistry::with_erasers`. |
| `Finisher` | runtime | `assemble` turns a job's parts into deliverables, usually through `dsr_archive::assemble`, which writes sealed volumes. `deliver` tells the subject (the "delivery" step). |
| `Finalizer` | runtime | An erasure's last phase: the host's final writes (delete the account, write a ledger entry), in the store's transaction, together with `JobStore::complete_finalize`. |
| `KeyProvider` | core | Wraps and unwraps the per-volume data key under the host's key-encryption keys. `dsr_archive::AesKeyRing` is a ready implementation over base64 AES-256 keys with rotation. |
| `PurgeAudit` | runtime | Records each expired or purged deliverable the sweeper deletes. |
| `Clock` | core | Time, for tests. `dsr_runtime::SystemClock` is the real one. |

A host uses, but does not implement, `JobStore`, `ArtifactStore` and `RestrictionStore`
(`dsr_store_pg::PgJobStore` implements all three), and `BlobStore` (`dsr_blob`).

### Restrictions

`RestrictionStore` records which host-defined `Purpose`s a subject restricted or objected to.
The engine enforces nothing itself: the host decides what each purpose stops. The record is the
table `dsr.processing_restrictions`, so a processing site should **join it in the statement that
selects whom to process**, not ask the store once per subject:

```sql
… AND NOT EXISTS (SELECT 1 FROM dsr.processing_restrictions r
                  WHERE r.purpose = $1 AND r.subject_ref = <subject>::text AND r.lifted_at IS NULL)
```

The partial index `(purpose, subject_ref) WHERE lifted_at IS NULL` serves exactly that query.
`restricted_subjects(purpose)` is for a batch job that cannot join. Writes take a `StoreTx` from
`begin()`, so the host can commit its own record of the request in the same transaction.
`schedule_lift` and `lift_due` exist for Art. 18(3), which requires telling the subject before a
lift: schedule the lift, notify the subject, and run `lift_due` periodically.

### Migrations

`dsr_store_pg::migrate(&pool)` creates schema `dsr` and keeps its history in
`dsr._sqlx_migrations`, apart from the host's own. Run it from the host's migration step,
**before** any host migration that refers to `dsr` (a `GRANT USAGE ON SCHEMA dsr`, say): it is
what creates the schema, so on a fresh database such a host migration fails if it runs first. A host that must not compile
`dsr-store-pg`'s checked queries (a tool binary, say) can embed the same directory with
`sqlx::migrate!` and the same schema and table name, as `services/bootstrap` does.

### Worker profiles

A `WorkerProfile` is what one process claims: task classes, concurrency, the largest partition
cost it takes, and its lease. `RuntimeConfig` names the light and heavy extract classes and the
cost that separates them. Typical splits:

- **One process:** claims the control class (plan, assemble, verify, deliver, finalize), light and
  heavy.
- **Scaled:** small workers take control and light work; a few large ones take heavy partitions
  with a high `max_task_cost`. Every class must be claimed by some process, or its tasks wait
  forever.

`PgStoreConfig::max_in_flight_per_job` stops one large job from taking every slot.

### Blob backends

- `FsBlobStore::new(root)` writes atomically and refuses symlinks and paths outside the root. The
  root must belong to the engine alone. A reader that must not write (an API serving downloads)
  uses `open_read_only`.
- `S3BlobStore::new(&S3Settings)` (feature `s3`) uses single `PutObject` for small blobs and
  multipart above 8 MiB, with the upload aborted on failure or cancellation. It also does ranged
  `GetObject`, paginated listing and `DeleteObjects` batches. Give the bucket an
  `AbortIncompleteMultipartUpload` lifecycle rule as the backstop for an abort that itself failed.
- Both pass the conformance suite in `crates/blob/tests/conformance.rs`. Run a new backend
  through it.

## Extraction checklist

To move the engine to its own repository:

1. **Files.** Move `crates/dsr/{core,store-pg,blob,runtime,archive}`, this README, and
   `crates/dsr/store-pg/migrations`. Move `crates/dsr/store-pg/tests/support/mod.rs` as well:
   `dsr-runtime`'s tests include it by path.
2. **Workspace dependencies.** Every manifest says `{ workspace = true }` for its third-party
   crates. Copy these entries, with the versions and features from this repository's root
   `Cargo.toml`, into the new workspace:
   `aes-gcm`, `async-trait`, `base64`, `bytes`, `flate2`, `futures`, `metrics`, `rand`, `secrecy`,
   `serde`, `serde_json`, `sha2`, `sqlx`, `thiserror`, `time`, `tokio`, `tokio-util`, `tracing`
   and `uuid`. Version and features are whatever this repository's root `Cargo.toml` says at the
   time. The directly-pinned ones (`object_store`, `zip`, the `=`-pinned `testcontainers`) move
   as they are. Copy `[workspace.lints]` too, since
   every crate takes `lints.workspace = true`.
3. **Migration history.** The history table is `dsr._sqlx_migrations`. A deployment that already
   ran these migrations from the host keeps that table, and the extracted crate must keep the same
   migration files, versions and checksums, or `migrate` refuses to run.
4. **sqlx offline data.** `dsr-store-pg` uses checked queries. Its offline cache is
   `crates/dsr/store-pg/.sqlx/`, which `cargo run -p xtask -- sqlx-prepare` writes separately from the
   host's. Move it with the crate, and regenerate it in the new repository with
   `cargo sqlx prepare` against a database where `dsr_store_pg::migrate` has run.
5. **CI.** The integration suites need Docker:
   `cargo test -p dsr-store-pg -p dsr-runtime -p dsr-blob --features integration`.
6. **Host side, unchanged.** The host keeps its sections, finisher, finalizer, key ring
   configuration and restriction purposes, and swaps path dependencies for the published
   versions.
