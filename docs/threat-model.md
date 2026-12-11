# Threat model

What tabula protects, against whom, and what it leaves to the host. Read it with
[format.md](format.md), which says what is stored, and [SECURITY.md](../SECURITY.md), which says
how to report a failure of anything below.

## What is protected

| Asset | Where it lives | Why it matters |
|---|---|---|
| Subject data in transit through an export | Extract parts and volumes in the blob store | It is the personal data the request is about. |
| Data keys | Wrapped in `tabula.jobs` (part keys) and `tabula.artifacts` (volume keys); unwrapped only in worker and download memory | Whoever unwraps one reads a job's parts or a volume. |
| Key-encryption keys (KEKs) | The host's `KeyProvider`; for `AesKeyRing`, a mounted Secret | Whoever holds them and the database unwraps every data key. |
| Download tickets and presigned URLs | Given to the subject; only a ticket's digest is stored | Each is a bearer credential for one volume. |
| The record of what was done | `tabula.jobs`, `tabula.tasks`, `tabula.erasure_ledger` and its blob copy, restrictions | A DPO's evidence that a request was carried out, and the input to re-applying erasures after a restore. |
| Subject identity | Job rows (`subject_ref`, identifiers), ledger digests | Linking a person to the fact that they made a request is itself personal data. |

## Actors

- **The subject**, and anyone who obtains their ticket or presigned URL.
- **A reader of the blob store**: a leaked bucket credential, a misconfigured public bucket, a
  backup of the bucket, the cloud provider.
- **A reader of the database**: a leaked read replica, a dump, a backup, a support engineer.
- **A host process with a bug**: a section that writes the wrong subject's rows, a log statement
  that prints a row.
- **Two engine processes racing**: a worker that lost its lease, a sweeper and a worker, two
  replicas after a partition.
- **An operator** rotating keys, restoring a backup, or moving to a new release.
- **A remote worker** (server mode): a service that serves some sections through the task API,
  possibly compromised, possibly holding another service's stolen token.

Out of scope: an attacker with code execution in a worker or API process, or with both the KEKs
and the database. Either reads everything the process can, by design.

## Threats and what stops them

### Reading exported data from storage

- Volumes are sealed with a per-volume data key in chunked AES-256-GCM; the key is stored only
  wrapped by a KEK the blob store never sees. A bucket-only leak reveals sizes and timing, not
  content.
- An AES ZIP volume (`DeliveryFormat::AesZip`) is protected by its entries' AE-2 encryption
  under a 128-bit random password, itself stored only wrapped. A bucket reader learns more than
  from a sealed volume: the number of entries, their compressed sizes and their numbered names
  (never section names). PBKDF2's 1000 SHA-1 rounds are fixed by the format; with a random
  password of that length they are not what an attacker would break. Whoever has the password
  and the blob, or a live presigned URL, reads the volume: the host shows the password to the
  subject only.
- With `Worker::with_part_keys`, extract parts are sealed at rest under a per-job key too. Without
  it, parts are plaintext NDJSON in the store until assembly removes them: a host that enables
  neither part sealing nor storage encryption exposes them to a bucket reader. Jobs planned
  before part sealing existed keep plaintext parts.
- Wrapped keys are bound to their record (artifact and volume, or job), and sealed chunks to
  their header and binding: copying a wrapped key or a blob onto another record does not make it
  open there.
- Volumes and parts are deleted at retention by the sweeper; orphans (a blob with no record,
  from a crashed write or a lost lease) are deleted after a grace period. Azure keeps
  uncommitted blocks of an aborted large upload for up to seven days, beyond the engine's reach;
  S3 needs an `AbortIncompleteMultipartUpload` lifecycle rule for the same case.

### Tampering with exported data

- Every chunk of a sealed volume is authenticated before any of its plaintext is released; a
  reader stops at the first chunk that fails. Dropped, reordered, repeated and truncated chunks
  fail, and a range read that ends the volume authenticates the final chunk's `last` flag.
- An AES ZIP volume is authenticated per entry, by the subject's archive tool checking each
  entry's MAC. The central directory and entry names are not authenticated: a bucket writer can
  drop or reorder entries, which `manifest.json` (itself an authenticated entry) shows. When the
  host streams one, it checks only its length.
- `manifest.json` lists every part with its SHA-256 and the volume that holds it, in every
  volume, so a subject can check a set of volumes for completeness.
- The format version is bound into every chunk, so a volume cannot be downgraded to the
  unversioned layout by stripping the header.

### Abusing download credentials

- Tickets are single-use, short-lived, random, and stored only as a digest (optionally an HMAC
  under a server secret, so a database reader cannot test guesses offline).
- `tabula-axum` asks the host's `Authorize` about the ticket's subject after redemption when it
  asks about downloads (`Authorize::asks_about_downloads`, off by default). The protection is
  the host's: an account suspended after minting cannot spend its ticket only if that policy
  refuses suspended subjects for `Operation::Download`. A refusal spends the ticket and gives
  the download back, so a restored account needs a new ticket. A host that does not ask allows
  every download; one that ends sessions should also call `TicketStore::void_tickets`.
- The host's answer is bounded by `RequestPolicy::download_check_timeout` (10 s, at most 30) and
  a dropped request gives its download back, so neither a slow host nor a client that hangs up
  keeps a volume's last download counted until the sweeper purges it.
- A presigned URL cannot be made single-use. It is minted per authorised download, returned as a
  `SecretString`, and lives minutes (`DeliveryChannel::PresignedRedirect`, 5 by default, at most
  an hour). Anyone who sees it in that window can fetch the blob as often as they like. Only AES
  ZIP volumes are redirected, so what they fetch still needs the password; a sealed volume is
  always streamed by the host.
- Withdrawing an export stops new deliveries and ticket redemptions, and a purged artifact is
  not served by a new grant. A presigned URL issued before stays valid until it expires, and its
  blob stays fetchable until the sweeper deletes it. `Delivery::check_drain` refuses a sweeper
  drain shorter than the redirect lifetime, so a URL for a volume's last download does not
  outlive its blob either.

### Personal data leaking into logs, metrics and errors

- Error types carry ids, counts and kinds, never row content or keys. `Debug` of key types,
  stores with credentials and wrapped keys omits the secret parts; secrets are held in `secrecy`
  types that wipe on drop.
- Metric labels are fixed sets (outcome, class, phase), never subject ids.
- Section code is the host's: a section that logs its rows leaks them. The same holds for the
  text of a `SectionError`: the job store keeps the first 1 KiB (`MAX_ERROR_BYTES`) of a failure
  message with the task and the job until the job is purged, and the audit trail keeps its own
  copy until the host sweeps it (`AuditStore::sweep_audit`, [operations.md](operations.md#audit-trail)),
  which a job purge does not shorten. `tabula-axum` shows that text to the subject only when the
  host sets `RequestPolicy::expose_failure_reason`. The conformance kit's
  error messages include the test subject's id on purpose, so give it one that cannot occur by
  chance.

### Doing work twice, or not at all

- Tasks are claimed under a lease; every write that settles a task compares the lease id, so a
  worker that lost its lease cannot settle, and a reclaimed task's output is written under a new
  lease's keys.
- An erasure is reported done only when every section's eraser has returned 0 and
  `verify_erased` answered `true`, and its finalize commits in the same transaction as the job's
  completion. With an `ExternalFinalizer` the host's writes cannot share that transaction: they
  run first, and the job completes only after they returned, so a crash between the two repeats
  the host's writes (which must be idempotent) and never reports an erasure the host did not
  make.
- A database restore rolls back the erasure ledger; the blob copy outlives it, and
  `reapply_erasures` queues erasures again for every subject it matches.
- The restore rolls back legal holds too, and the blob ledger does not record them. The
  re-queued erasures plan from the restored holds, so a hold placed after the backup keeps
  nothing unless it is placed again before `reapply_erasures` runs. The host has each one as a
  `hold.placed` event (webhook or audit export).

### Key compromise and rotation

- A KEK can be rotated without re-encrypting anything: the ring wraps with its current key and
  unwraps with any key it holds. `ReloadingKeyRing` picks up a changed Secret without a restart;
  a reload that fails keeps the ring in use, so a broken update cannot take the keys away.
- Rotation protects data wrapped after it. It cannot revoke what an attacker already holds:
  with a leaked KEK and copies of the database and the blobs, the data that KEK wrapped stays
  readable to them whatever the host does next. Removing the KEK from the ring only makes that
  data unreadable to the host. What limits the exposure is that the blobs themselves are deleted
  at retention, so later copies hold less.
- The ring refuses a missing current key, malformed keys and single-byte placeholders at start,
  so a process cannot start sealing under a key everybody knows.

### Linking a person to a request

- The erasure ledger stores an HMAC of the subject under the host's `LedgerKey`, never the id.
  Keep that key outside the database: with it, a reader can test whether a known id erased
  their account.
- Job rows keep the subject reference and identifiers for the life of the job record; the host
  decides how long finished jobs are kept, by the sweeper's `job_retention` or on its own.
  Pruning a job does not remove every link between that request and its person. Until the host
  sweeps the audit trail, a `task.failed` event keeps the failure text, which can name the
  subject if a section put it there, and a `section.exempted` event keeps the job id and the
  hold id, while the hold's own row keeps the subject reference until the host deletes it.
  An erasure's keyed digest in the ledger stays as well.

### A remote worker overreaching (server mode)

- Every call to `tabula-server`'s task API carries a JWT, checked against the issuer's keys or
  by a Kubernetes `TokenReview`. A token alone grants nothing: the principal it proves needs a
  scope naming its sections, and a section has one owner.
- A worker registers and claims only its own sections (`svc.<name>`), so it is never handed
  another section's identifiers. Workers serve every tenant of their sections; the tenant
  scope limits only which restrictions a worker may watch.
- Lease tokens are sealed with AES-256-GCM under a key the replicas share, with the principal
  as associated data: a worker cannot read or change one, and another principal cannot use a
  stolen one. The store's lease still fences every settle.
- Workers never hold keys: the server seals the rows they send with the job's part key, so a
  compromised worker cannot read other sections' parts or volumes. Through the API it still
  reads the subject ids and identifiers of its own sections' tasks, and from
  `WatchRestrictions` the subject ids and purposes of every restriction in its tenant scope,
  which is every tenant unless the scope names some: narrow the tenant scope to narrow that. Rows must be JSON objects
  within size limits; a planned row-schema check is not enforced yet.
- Failure messages are capped and scrubbed of the task's subject id and identifier before they
  reach `last_error`.

## What the host must do

- Keep KEKs out of the database and its backups, and give the API process the ring only if it
  serves downloads.
- Enable `Worker::with_part_keys`, or storage-level encryption, so parts are not plaintext at
  rest.
- Give each blob store its own bucket or a non-overlapping prefix, private, and set the
  provider's lifecycle rule for incomplete uploads.
- Join `tabula.processing_restrictions` in every statement that selects whom to process for a
  restricted purpose, or check `RestrictionCache` (treating a `RestrictionCacheError` as restricted)
  where a join is not possible; the engine records restrictions but enforces nothing.
- Authenticate the subject before minting a ticket, and keep ticket and URL lifetimes short.
  `tabula-axum` carries the ticket in the download path: keep that path out of access logs, or
  accept that a logged ticket is already spent or expires within `RequestPolicy::ticket_ttl`.
- Review sections for logging of row data and for row data in their error messages, and run
  the conformance kit against them.
- Give the filesystem blob store a root only the engine can write to: it checks each path for
  symlinks before using it, so a process that can write under the root could swap a directory
  for a link between the check and the open.
- In server mode, keep the lease token key secret and the same on every replica, give each
  service its own ServiceAccount (shared tokens are not supported), and expose the task API
  only to the services that need it.

## Known gaps

- No KMS or HSM adapter: KEKs are AES-256 keys the host holds (planned only on demand).
- No signed, exportable audit report per request yet.
- GCS and Azure have not been run through the blob conformance suite.
