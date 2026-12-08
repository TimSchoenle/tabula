# tabula-testkit

Test helpers for hosts of the [tabula](../../README.md) engine.

- `conformance`: `check_export` and `check_erasure` hold a host's sections to the contract the
  engine relies on (deterministic plans, complete and idempotent erasure, and errors that do not
  quote the subject's id or its identifier in the section's namespace). Other personal data in an
  error, such as a name, is not detected.
- `memory`: `MemoryStore` and `MemoryBlobStore`, to run the worker in tests without Postgres or a
  bucket. They follow the Postgres store and the blob contract as the conformance suites pin it;
  behaviour the suites do not cover can differ (listing under a prefix that is itself a blob's
  key, for one).
- `stores` and `blobs`: conformance suites for store and blob backends, as macros that expand
  to one test per check (`job_store_conformance!`, `restriction_store_conformance!`,
  `audit_store_conformance!`, `event_outbox_conformance!`, `blob_record_conformance!`, `blob_store_conformance!`).
