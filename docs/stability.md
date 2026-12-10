# Stability and upgrades

From 1.0, tabula follows [Semantic Versioning](https://semver.org) for everything this page
lists. Every crate in the workspace, `tabula-server` and its image share one version and one tag
(`vX.Y.Z`), and the changelog lists every breaking change under its release. Before 1.0, a minor
release may break any of it; the changelog says what.

A **major** release may break what is listed below. A **minor** release adds to it and does not
break it. A **patch** release fixes bugs. One exception: a security fix that cannot be made
compatible ships in a minor or patch release, and its changelog entry says what breaks and why.

## What is covered

| Surface | Stable from 1.0 | May change in a minor release |
|---|---|---|
| Rust API of the `tabula-*` crates | Public items, their signatures and documented behaviour | New items; new fields on `#[non_exhaustive]` structs; new variants of `#[non_exhaustive]` enums; provided (defaulted) trait methods |
| Store contract (`JobStore`, `ArtifactStore`, `TicketStore`, `RestrictionStore`, ... and the records they exchange) | Required methods and the fields of the records a store builds | New provided methods; new checks in `tabula-testkit`'s conformance macros, which a store that relied on unspecified behaviour may then fail |
| Task API (`proto/tabula/task/v1`) | The `tabula.task.v1` package, checked by `buf breaking` with the `FILE` rules | New RPCs, messages, fields and enum values, with the protocol's minor version raised |
| Database schema `tabula` | The data in it, carried forward by migrations | New migrations; tables and columns the engine adds, changes or drops for its own use |
| Blob formats (volumes, parts, wrapped keys, ledger entries, [format.md](format.md)) | Everything a release wrote stays readable by every later 1.x release | New format versions, written once every reader in a supported mixed-version window understands them |
| Exports (`manifest.json`, `README.html`) | Fields of the manifest's current `schema_version` | New fields, with `schema_version` raised |
| Audit trail, event outbox and webhooks | Event kinds, their fields and the webhook signature | New event kinds and new fields |
| Configuration (`SweeperConfig`, `RuntimeConfig`, the settings types, `tabula-server`'s keys, `TABULA_*` variables) | Key names, value formats and defaults | New keys with defaults that keep the old behaviour |
| Metrics | Names, label names and what they count | New metrics and new label values |
| `tabula-admin` | Commands, flags and the JSON-lines output fields | New commands, flags and fields |
| Minimum supported Rust version (`rust-version` in `Cargo.toml`) | | Raised in a minor release, never in a patch release, and noted in the changelog |

Not covered: items marked `#[doc(hidden)]`, the `testing` features, anything under
`crates/proto/src/gen` beyond what the `.proto` file promises, the Grafana dashboard, log
messages and their fields, error message text, the order of rows in a listing that documents no
order, and the layout of tables in the `tabula` schema. Hosts must not read or write the `tabula`
schema directly: go through the store traits or `tabula-admin`. The one exception is the
restriction join the [README](../README.md) and [threat model](threat-model.md) describe: the
`(tenant_id, purpose, subject_ref)` columns of `tabula.processing_restrictions` and the
`lifted_at IS NULL` filter keep their meaning, and only a major release changes them.

Consumers of events and exports ignore what they do not know: an unknown event kind, an unknown
field, or a manifest `schema_version` above the one they were written for, which they should
treat as unsupported rather than guess at. Webhook receivers subscribed to every kind receive new
kinds after an upgrade.

### Store contract

Types a store implementation builds (`ClaimedTask`, `JobRecord`, `PurgeClaim`, `Restriction`,
`AuditEvent`, `DownloadGrant` and the other records the store traits return, and `Completion`,
`NewTask` and `NewArtifact`, which the engine hands to a store) are exhaustive structs: a field
added to one of them changes what every store has to persist, which is a breaking change for
store implementations either way. Such a change waits for a major release, as does a field
added to the other exhaustive structs a store returns, such as `ReapReport`. Structs marked
`#[non_exhaustive]` (`NewJob`, `NewHold`, the configuration types, `SweepReport` and the other
reports so marked) are built with their constructors, so a minor release can add fields to them.

### Task API

`tabula.task.v1` changes only additively. CI runs `buf breaking` with the `FILE` rules against the
base branch of every pull request and against the latest release tag, so a change that would
break generated code or the wire format fails the build. A breaking change is a new package
(`tabula.task.v2`), served next to `v1` for at least one major release.

Each side reports its protocol version (`tabula_proto::task::v1::PROTOCOL`) when a worker
registers a section. The server accepts workers of its own major version, at its own minor
version or one below; a newer worker, or one two minors behind, is refused with
`FAILED_PRECONDITION`. Upgrade the server first, then the workers, one minor version at a time.

### Deprecation

An API, configuration key or `tabula-admin` command is deprecated (`#[deprecated]`, a warning at
startup, or a note in `--help`) in at least one minor release before a major release removes it.
The changelog names its replacement.

## Upgrades

### Within a major version

Any 1.x release upgrades to any later 1.y release directly: migrations are cumulative, and each
one runs once. Read the [upgrading notes](operations.md#upgrading) of every release in between,
then:

1. Back up the database.
2. Run the new release's migrations (`tabula_store_pg::migrate`, `tabula-server` started with
   `migrate` on, or the exported migrations for an external tool,
   [operations.md](operations.md#migrations)). Migrations run
   while the previous release keeps working, unless the upgrading notes say otherwise; slow ones
   build their indexes `CONCURRENTLY` or fill in batches.
3. Start the new release's workers, servers and sweepers, and stop the old ones. Processes of two
   adjacent minor releases may run side by side, sharing the database and the blob stores, except
   where the upgrading notes ask to drain the old workers first.

A migration is never edited once released (`crates/store-pg/tests/migrations.rs` pins each one by
its SHA-384), so a database migrated by one release is migrated the same way by every later one.

### Downgrades

Not supported once the new release's migrations ran: an older release may not understand the
rows or blobs a newer one wrote. To go back, restore the backup taken before the upgrade,
re-place any legal hold placed since, then replay erasures recorded since (`reapply_erasures`)
so that no erased subject comes back, in the order
[runbook.md](runbook.md#after-a-database-restore) gives.

### Across a major version

Upgrade to the latest minor release of the old major version first, and let it run until its
upgrading notes are satisfied (drained workers, finished backfills). Then follow the next major
release's upgrading notes, which list what changed and in what order to roll it out.

### Support

The latest minor release of the current major version gets bug and security fixes. After a new
major release, the latest minor release of the previous major version gets security fixes for six
months.
