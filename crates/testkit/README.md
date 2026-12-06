# tabula-testkit

Test helpers for hosts of the [tabula](../../README.md) engine.

- `conformance`: `check_export` and `check_erasure` hold a host's sections to the contract the
  engine relies on (deterministic plans, complete and idempotent erasure, no subject data in
  errors).
- `memory`: `MemoryStore` and `MemoryBlobStore`, with the semantics of the Postgres store and the
  blob backends, to run the worker in tests without Postgres or a bucket.
- `stores` and `blobs`: conformance suites for store and blob backends, as macros that expand
  to one test per check (`job_store_conformance!`, `restriction_store_conformance!`,
  `blob_record_conformance!`, `blob_store_conformance!`).
