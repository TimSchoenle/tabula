# tabula-archive

Encrypted ZIP64 export volumes for the [tabula](../../README.md) engine.

- `assemble` turns a job's NDJSON parts into ZIP64 volumes with `manifest.json` and
  `README.html`, sealed as they are written.
- `open_volume` and `open_volume_range` authenticate every chunk before releasing it.
- `PartKey` seals extract parts at rest under one data key per job.
- `AesKeyRing` is a `KeyProvider` over AES-256 key-encryption keys with rotation;
  `ReloadingKeyRing` loads one from a directory (a mounted Kubernetes Secret) and picks up
  changes without a restart. See [docs/operations.md](../../docs/operations.md#key-encryption-keys).

The byte layout of volumes, parts and wrapped keys is in
[docs/format.md](../../docs/format.md). Feature `testing` exposes a volume sealer for fuzzing and
reader tests; it is not for production.

Feature `serde` adds `ArchiveSettings` and `KeyRingSettings` and deserializes `Terms`;
feature `describe` adds their terrace-describe schema (see the
[repository README](../../README.md#configuration)).
