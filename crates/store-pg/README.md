# tabula-store-pg

Postgres implementation of `JobStore`, `ArtifactStore`, `TicketStore`, `RestrictionStore`,
`RestrictionFeed`, `AuditStore` and `EventOutbox` for the [tabula](../../README.md) engine, in its
own schema `tabula`. Triggers write the audit trail (`tabula.job_events`) in the transaction of each change;
`EventOutbox` hands it to consumers in `(txn, seq)` order and wakes them with `NOTIFY tabula_events`.

- `migrate(&pool)` applies the schema and keeps its history in `tabula._sqlx_migrations`.
- `export_migrations(dir, format)` writes the same migrations as Flyway, Liquibase or plain SQL
  files for hosts that run their own migration tool; see
  [docs/operations.md](../../docs/operations.md#migrations).
- `PgJobStore` is the store; `PgStoreConfig` tunes retries, deferral and per-job concurrency.
- Queries are checked at compile time against the offline cache in `.sqlx/`, so a consumer needs
  no database to build it.

Feature `integration` runs the store tests against Postgres: a container (needs Docker), or the
server `TABULA_TEST_DATABASE_URL` names.

Feature `serde` deserializes `PgStoreConfig`; feature `describe` adds its terrace-describe schema
(see the [repository README](../../README.md#configuration)).
