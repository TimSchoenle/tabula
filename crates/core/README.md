# tabula-core

Types, the job and task state machine, and the traits of the [tabula](../../README.md) engine. No
I/O: stores, blob backends and hosts implement the traits defined here.

- Sections: `Section`, `SectionEraser`, `SectionRegistry`, their contexts and policies.
- Stores: `JobStore`, `ArtifactStore`, `TicketStore`, `RestrictionStore`, `AuditStore`,
  `StoreTx`.
- Blobs: `BlobStore`, `BlobKey`, `KeyFanout`, and placement over several stores (`BlobStores`,
  `Placement`, `Single`, `ByClass`, `Shards`, `Residency` by job `Region`, `PlacementSettings`).
- Keys: `KeyProvider`, `WrappedKey`; tickets: `TicketHasher`; the erasure ledger's `LedgerKey`.
- Subjects: `SubjectRef` (tenant and id), `SubjectIdentifiers`, `SubjectResolver`.
- Deadlines: `statutory_deadline`, extensions.
- Events: `EventKind`, `EventOutbox` and `EndpointCursor`, the audit trail read as an outbox.
- Restrictions for services that cannot join: `RestrictionFeed` (changes since a
  `RestrictionCursor`) and `RestrictionCache`, a local copy that refuses to answer when stale.

The integration guide is the [repository README](../../README.md); stored formats are in
[docs/format.md](../../docs/format.md).

Feature `serde` deserializes `WorkerProfile`; feature `describe` adds its terrace-describe schema
(see the [repository README](../../README.md#configuration)).
