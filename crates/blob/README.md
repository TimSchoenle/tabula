# tabula-blob

Blob stores for the [tabula](../../README.md) engine.

| Store | Feature | Notes |
|---|---|---|
| `FsBlobStore` | always | Atomic writes, refuses symlinks and paths outside its root; `open_read_only` for readers. |
| `ObjectBlobStore::new` | `object` | Over any `object_store` client the host builds (re-exported as `tabula_blob::object_store`). |
| `ObjectBlobStore::s3` | `s3` | Any S3-compatible bucket; presigned GETs. |
| `ObjectBlobStore::gcs` | `gcs` | Google Cloud Storage; presigned GETs with a service account key. |
| `ObjectBlobStore::azure` | `azure` | Azure Blob Storage; presigned GETs. |

Every object store takes an optional key prefix, so one bucket can hold several stores whose
prefixes do not nest. Backend caveats (multipart cleanup, Azure's uncommitted blocks) are in the
[repository README](../../README.md#blob-backends).

Feature `integration` runs the conformance suite against a RustFS container (needs Docker).

Feature `serde` adds `BlobStoreSettings`, one store as configuration names it (`backend` plus
that backend's section), which `open` builds read-write or read-only; feature `describe` adds
the terrace-describe schema of it and of each backend's settings (see the
[repository README](../../README.md#configuration)).
