# Stored formats

What tabula writes to a blob store and keeps in its tables, byte for byte where it matters. A
reader written from this document must open what the crates write. The code is the reference
where the two differ, and a difference is a bug in one of them.

## Blob keys

Every key is relative to the store (and to its prefix, for an `ObjectBlobStore` with one).

| Key | What |
|---|---|
| `jobs/<job>/sections/section-<section>/part-<seq>.<lease>.ndjson` | One extract part: a section's rows for one partition, as written by one lease. `<seq>` is five digits. |
| `jobs/<job>/archive/<lease>/volume-<n>.zip.enc` | One sealed export volume. `<n>` is three digits, from 1. |
| `ledger/<tenant>/<yyyy-mm>/<digest>.json` | The blob copy of an erasure ledger entry. |
| `.tmp/<uuid>.tmp` | A write in progress of `FsBlobStore`, renamed into place when complete; the sweeper removes old ones. |

The record of each part and artifact (`tabula.parts`, `tabula.artifacts`) names its key and
its store. A blob under `jobs/` with no record under that store is an orphan, and the sweeper
deletes it after the orphan grace period. Ledger copies under `ledger/` are not swept as orphans:
`LedgerKeeper` deletes them after their retention.

## Wrapped data keys

Every volume and every sealed job has its own random 256-bit data key, stored only wrapped by the
host's `KeyProvider`. The record keeps the wrapping key's id next to the bytes, so a reader knows
which key-encryption key to use.

`AesKeyRing` wraps with AES-256-GCM:

```text
0x01 || nonce (12 bytes, random) || ciphertext (as long as the key) || tag (16 bytes)
```

A data key is 32 bytes, so its wrapped form is 61 bytes. An AES ZIP password secret is 16, so its
wrapped form is 45.

The associated data is the context below. A wrapped key copied onto another record does not
open, because its context differs.

| Wrapped for | Context |
|---|---|
| A volume | artifact id (16 bytes, UUID), then the volume number (u32, big-endian) |
| A job's parts | the bytes `tabula-part\0`, then the job id (16 bytes, UUID) |
| An AES ZIP volume's password | the bytes `aes-zip\0`, then the volume's context above |

## Sealed streams (volumes and parts)

Volumes and parts are sealed with AES-256-GCM in the STREAM construction (`aead-stream`'s
`StreamBE32`): the plaintext is cut into 64 KiB chunks, the last one holding 1 to 64 KiB (or
nothing, for an empty plaintext), and each chunk is sealed with its own nonce.

```text
header (5 bytes)  "TBLV" || 0x01
prefix (7 bytes)  random
chunk 0           64 KiB ciphertext || 16-byte tag
…
chunk k (last)    ≤ 64 KiB ciphertext || 16-byte tag
```

- The nonce of chunk `i` is `prefix || i as u32 big-endian || last`, where `last` is `0x01` for
  the final chunk and `0x00` otherwise. A dropped, repeated, reordered or truncated chunk fails
  to authenticate, and so does a stream cut at a chunk boundary.
- The associated data of every chunk is the header followed by the binding: the volume's
  context from the table above, or for a part `tabula-part\0 || <blob key>`. A part therefore
  opens neither as a volume nor under another key.
- An empty plaintext is one empty final chunk.
- The stored size is `5 + 7 + plaintext + 16 * max(1, ceil(plaintext / 65536))`. The artifact
  record fixes both sizes, which is how a reader tells the formats apart (below).

A reader refuses any version byte other than `0x01`: the header is bound into every chunk, so it
cannot be altered without failing the first chunk.

### Unversioned volumes

Volumes written by tabula's predecessor have no header, and their associated data is the binding
alone. The layout is otherwise the same, so the stored size is 5 bytes smaller. `open_volume`
and `open_volume_range` pick the format whose size matches the record. Nothing writes this
format any more; it is read until the last such volume expires (see
[operations.md](operations.md#legacy-data)).

### Ranged reads

`open_volume_range(start, end)` reads the prefix and only the chunks that cover the plaintext
range, authenticates each, and slices the result. A range that reaches the end of the volume
must authenticate the final chunk with its `last` flag, so a swapped tail is caught.

## Parts

A part holds NDJSON: one JSON object per line, one line per row, written by the section. A job
planned with a part key (`Worker::with_part_keys`) stores its parts sealed as above under the
job's data key. A job planned before parts were sealed stores them as plaintext and keeps no
part key; assembly reads both.

## Volumes

The plaintext of a volume is a ZIP64 archive, written in one pass:

- Every entry is DEFLATE with a data descriptor (general purpose flag bit 3), "version needed"
  20, or 45 with ZIP64 extra fields when an entry or offset needs them. Entries are made by UNIX
  with mode `0600`.
- `sections/<section>/part-<seq>.<ext>` holds one part, in the archive's encoding
  (`ExportEncoding`): `ndjson` copies the part as stored; `json` writes `[`, then each row on
  its own line after `\n` (the first) or `,\n`, then `\n]\n` (`[]\n` for no rows); `csv`
  writes RFC 4180 with CRLF line ends, a header row of the part's top-level keys (none for an empty part), each
  row's new keys sorted and appended in row order, strings as they are, `null` and missing keys
  as empty cells, and other values as their JSON text from the part, so numbers keep every
  digit. `<ext>` is the encoding's name. A section's
  parts may spread over several volumes; a part never splits.
- `manifest.json` and `README.html` are in every volume.

The download name is `<prefix>-export-<job>-<nnn>.zip` (`volume_file_name`).

### AES ZIP volumes

A volume written with `DeliveryFormat::AesZip` (`tabula.artifacts.format = 'aes_zip'`) is not
sealed: the archive itself is stored, under `…/volume-<nnn>.zip`, and its entries are encrypted
with AE-2, as WinZip's AE-x specification lays it out:

- Each entry has general purpose flag bit 0 set, compression method 99, "version needed" 51,
  and the extra field `0x9901` (`size 7`, vendor version 2, vendor id `AE`, strength 3 for
  AES-256, actual method 8 for DEFLATE). The CRC is 0 in the headers and the descriptor, as AE-2
  prescribes.
- The entry data is `salt (16) || password verifier (2) || AES-256-CTR(DEFLATE output) ||
  HMAC-SHA1(ciphertext)[..10]`. PBKDF2-HMAC-SHA1 with 1000 rounds over the password and salt
  gives 66 bytes: the AES key, the HMAC key, then the verifier. The counter is 128-bit
  little-endian, starting at 1.
- Parts are named `parts/part-<n>.<ext>`, numbered over the whole job in manifest order, since
  names are not encrypted. `manifest.json` and `README.html` keep their names.

The password is 16 random bytes, written as 26 characters of unpadded RFC 4648 base32
(`A`–`Z`, `2`–`7`). The 16 bytes are what `wrapped_key` holds, wrapped like a data key under the
context `"aes-zip\0" || artifact id (16 bytes) || volume (u32 BE)`, so a wrapped password and a
wrapped data key never open in each other's place. `sha256` and `bytes` describe the stored
archive.

### `manifest.json`

```json
{
  "schema_version": 2,
  "job_id": "…",
  "as_of": "2026-12-06T10:00:00Z",
  "encoding": "ndjson",
  "volumes": [{ "number": 1, "file_name": "…", "entries": ["sections/profile/part-00001.ndjson"] }],
  "parts": [{ "section": "profile", "path": "sections/profile/part-00001.ndjson",
              "volume": 1, "rows": 12, "bytes": 3456, "sha256": "…" }],
  "sections": [{ "name": "profile", "…": "the section's export policy" }]
}
```

Every volume carries the same manifest, so any one of them lists what all of them must hold.
`sha256` and `bytes` describe the entry's uncompressed data as it is in the archive, after
conversion to `encoding` (`ndjson`, `json` or `csv`); `rows` is the section's row count.
`schema_version` rises with any change a reader could trip over: 2 added `encoding`.

### `README.html`

A human-readable description of every section: purpose, legal basis, retention and recipients,
from `Section::describe`. Its markup is not a contract.

## Erasure ledger entries

`tabula.erasure_ledger` and its blob copy hold, per finished erasure, the tenant, a digest of
the subject, the job id and the time it finished. The digest is the lowercase hex
HMAC-SHA256 under the host's `LedgerKey` of

```text
u64 BE length of the tenant || tenant (UTF-8) || u64 BE length of the subject id || subject id (UTF-8)
```

so no pair of tenant and id digests like another. The subject id itself is stored nowhere.

## Audit events

`tabula.job_events` holds one row per audited change: `seq` (rising), `tenant_id`, `job_id`
(null for the event of a restriction, a legal hold, a rectification, or a notice not about an
erasure), `at`, `action` and `detail` (JSONB). Triggers on `jobs`, `tasks`, `artifacts`,
`processing_restrictions`, `legal_holds`, `erasure_exemptions`, `rectifications` and
`recipient_notices` write it in the transaction of the change; no
foreign key ties it to the rows it describes. Actions and their detail keys:

| `action` | `detail` |
|---|---|
| `job.created` | `kind`, `deadline`, `region` |
| `job.status` | `from`, `to`, `error` (when `to` is `failed`) |
| `job.deadline_extended` | `deadline`, `original`, `reason` |
| `part.recorded` | `section`, `seq`, `rows`, `bytes` |
| `section.erased` | `section`, `seq` |
| `section.verified` | `section` |
| `task.failed` | `phase`, `section`, `error` |
| `artifact.created` | `artifact`, `volume`, `bytes`, `expires_at` |
| `artifact.downloaded` | `artifact`, `volume`, `downloads` |
| `artifact.purged` | `artifact`, `volume`, `reason` |
| `restriction.created` | `restriction`, `purpose`, `basis` |
| `restriction.upgraded` | `restriction`, `purpose`, `basis` (now `objection`) |
| `restriction.lift_scheduled` | `restriction`, `purpose`, `due` |
| `restriction.lifted` | `restriction`, `purpose` |
| `section.exempted` | `section`, `hold`, `basis` |
| `hold.placed` | `hold`, `basis`, `sections` (`null` for all), `until` |
| `hold.released` | `hold` |
| `rectification.recorded` | `rectification`, `sections` |
| `notice.required` | `notice`, `recipient`, `cause` (`{"kind", "id"}`; the job's trail for an erasure) |
| `notice.settled` | `notice`, `recipient`, `outcome` |

Times are RFC 3339 strings. `AuditEvent` serializes as `{"seq", "job", "tenant", "at",
"action", "detail"}`.

### Audit reports

`audit_report` writes UTF-8 JSON:

```json
{
  "type": "tabula-audit-report",
  "schema_version": 1,
  "job_id": "…",
  "key_id": "audit-2027",
  "generated_at": "2027-01-15T08:00:00Z",
  "events": [{ "seq": 1, "job": "…", "tenant": "default", "at": "…",
               "action": "job.created", "detail": { "kind": "erase", "…": "…" } }]
}
```

The signature is plain Ed25519 (RFC 8032) over the body's exact bytes, under the key published
as `key_id`; nothing is prefixed or hashed first.

### Event outbox

Each `job_events` row also carries `txn`, the id of the transaction that wrote it. Consumers read
events in `(txn, seq)` order and only from transactions older than every transaction still
running (`pg_snapshot_xmin`), so an event committed late never lands behind a cursor that already
moved on. `job.status` details carry the job's `kind` from migration 0025 on; earlier rows lack
it. A statement trigger sends `NOTIFY tabula_events` after each insert.

`tabula.event_cursors` holds one row per consumer (`endpoint`, `txn`, `seq`): the last position
it moved past. `tabula.event_retries` holds deliveries that failed (`endpoint`, `seq`,
`attempts`, `retry_at`, `last_error`); `retry_at` is null once a delivery is given up on.
Sweeping the trail removes the retries of the events it removes; cursors stay until the operator
deletes them, and deleting a cursor removes its retries.

### Webhook requests

`WebhookDispatcher` posts `application/json`:

```json
{
  "type": "job.ready",
  "timestamp": "2027-01-15T08:00:00Z",
  "data": { "job_id": "…", "tenant": "default", "seq": 42,
            "detail": { "kind": "export", "from": "running", "to": "succeeded", "error": null } }
}
```

`detail` is the audit event's detail; `job_id` is null for `restriction.changed`. Headers: `webhook-id: evt_<seq>` (stable across retries),
`webhook-timestamp` (Unix seconds of the attempt), `webhook-signature: v1,<base64>`, the
HMAC-SHA256 of `<id>.<timestamp>.<body>` under the decoded `whsec_` secret, as Standard Webhooks
specify. A 2xx answer settles the delivery; anything else, or no answer within the timeout, is
retried.

## Restriction feed

`tabula.processing_restrictions` carries, from migration 0026, `changed_txn` and `changed_seq`
(the transaction and the sequence number, from `tabula.restriction_changes_seq`, of the row's last
change) and `changed_at` (when it happened, by the store's clock; a writer that leaves it unset
gets `lifted_at`, else `since`). A trigger sets both numbers on insert and moves them forward
whenever `basis`, `lifted_at`, `lift_due_at` or `lift_note` change; rows that existed before the
migration took positions in migration 0027's batches. The feed reads rows ordered by
`(changed_txn, changed_seq)` and hands out only those below `pg_snapshot_xmin`, as the event
outbox does; when a committed row above it would be next, the page says it held changes back
(`RestrictionPage::held_back`). Its cursor is the last row's pair written as `<changed_txn>.<changed_seq>`. The memory store writes
`0.<n>`, `n` counting changes. Rows are never deleted, so the feed never has to report a removal.

## Download tickets

`tabula.download_tickets` keeps a ticket's digest only: 64 lowercase hex characters, SHA-256 of the ticket by
default or HMAC-SHA256 under the host's secret with `TicketScheme::hmac`.
