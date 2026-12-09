# tabula-archive

Encrypted ZIP64 export volumes for the [tabula](../../README.md) engine.

- `assemble` turns a job's NDJSON parts into ZIP64 volumes with `manifest.json` and
  `README.html`, sealed as they are written. `ArchiveConfig::with_encoding` writes the parts as
  JSON arrays or CSV instead of NDJSON (`ExportEncoding`). `ArchiveConfig::with_parallel_compression`
  compresses several parts of a volume at once within a memory ceiling; the archive is the same.
- `open_volume` and `open_volume_range` authenticate every chunk before releasing it.
- `ArchiveConfig::with_format(DeliveryFormat::AesZip)` writes AE-2 encrypted ZIPs instead, under
  a wrapped password per volume that `zip_password` reveals to the host.
- `Delivery` serves a redeemed download grant: streamed by the host, or as a redirect to a
  presigned URL of the blob store for an AES ZIP.
- `PartKey` seals extract parts at rest under one data key per job.
- `audit_report` signs a job's audit trail with Ed25519 (`ReportKey`); `verify_report` checks
  one.
- `AesKeyRing` is a `KeyProvider` over AES-256 key-encryption keys with rotation;
  `ReloadingKeyRing` loads one from a directory (a mounted Kubernetes Secret) and picks up
  changes without a restart. See [docs/operations.md](../../docs/operations.md#key-encryption-keys).

The byte layout of volumes, parts and wrapped keys is in
[docs/format.md](../../docs/format.md). Feature `testing` exposes a volume sealer for fuzzing and
reader tests; it is not for production. Feature `metrics` (on by default) records to the `metrics` facade; without it the crate does
not depend on `metrics` and records nothing.

Feature `serde` adds `ArchiveSettings`, `DeliverySettings` and `KeyRingSettings` and
deserializes `Terms`;
feature `describe` adds their terrace-describe schema (see the
[repository README](../../README.md#configuration)).
