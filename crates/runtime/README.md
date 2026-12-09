# tabula-runtime

The worker and the sweeper of the [tabula](../../README.md) engine.

- `Worker` claims tasks for its `WorkerProfile`, runs plans, extracts, erasures, verification,
  assembly (through the host's `Finisher`), delivery and finalize (through the host's
  `Finalizer`, in the store's transaction, or its `ExternalFinalizer`, before it), and keeps its
  lease alive while it works. `with_part_keys` seals extract parts at
  rest; `with_resolver` resolves missing subject identifiers; `with_erasure_ledger` records
  finished erasures.
- `Sweeper` deletes expired and purged deliverables, the blobs of finished jobs, and orphans,
  in every configured blob store, and, with a `job_retention`, the rows of jobs that ended
  longer ago.
- `LedgerKeeper` keeps the erasure ledger's blob copy; `reapply_erasures` queues erasures again
  after a database restore.

`examples/minimal.rs` is a complete host:

```sh
TABULA_DATABASE_URL=postgres://user:pass@localhost/scratch \
TABULA_KEK="$(openssl rand -base64 32)" \
  cargo run -p tabula-runtime --example minimal
```

Feature `serde` deserializes `RuntimeConfig` and `SweeperConfig`; feature `describe` adds their
terrace-describe schema. Their `validate` methods check what deserialization cannot (see the
[repository README](../../README.md#configuration)). Feature `metrics` (on by default) records to the `metrics` facade; without it the crate does
not depend on `metrics` and records nothing.
