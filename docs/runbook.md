# Runbook

What to do when tabula needs an operator. Each entry says how to recognise the situation, how
to find its cause, and what to do. [operations.md](operations.md) covers planned work: key
rotation, migrations and upgrades.

## Tools

- **Dashboard**: import [deploy/grafana/tabula.json](../deploy/grafana/tabula.json) into
  Grafana and pick the Prometheus data source. `tabula-server` serves the series on
  `GET /metrics` once `[metrics]` is configured. An embedded host serves them through its own
  `metrics` recorder; call `tabula_runtime::metrics::describe()` (and the `archive` and `http`
  equivalents) once at startup.
- **`tabula-admin`** ships in the `tabula-server` image and reads the same configuration, so
  `kubectl exec deploy/tabula-server -- tabula-admin …` works as is. It prints JSON lines, so
  pipe it through `jq`. It never prints a subject id or free text (hold reasons, notes, host
  references). Its arguments do land in shell history, which matters for `holds`, the only
  commands that take a subject id.
- **Logs**: JSON on stdout. Task failures are logged with the job, task and section. Store
  errors appear in the log; jobs only carry a generic message.

## A job failed

Symptoms: `job.failed` webhooks, `tabula_task_failures_total` rising, or the host shows a failed
request.

1. `tabula-admin jobs failed --kind erase` (or `export`) lists recent failures with their errors.
   `tabula-admin jobs show <job>` prints the job, every task with its attempts and last error,
   and the audit trail.
2. Read the failed task's `last_error`:
   - *"the subject is under legal hold …"* or *"legal hold … keeps section …"*: the erasure was
     refused on purpose, see [Legal holds](#legal-holds). Do not retry until the hold is
     released or changed.
   - *"section … keys its data by namespace …"*: the job lacks an identifier and no resolver
     found one. The host must create a new job with the identifier.
   - *"section … is gone"*: see [A remote section went away](#a-remote-section-went-away).
   - A source error (timeouts, 5xx from a processor API, a database error class): fix the
     source first.
3. `tabula-admin jobs retry <job>` queues the failed tasks again with fresh attempts. It
   returns `"retried": false` when the job is not failed. A store error saying a blob sweep is
   still running means you should wait out the sweep's hold and retry. An export whose sweep
   has begun is planned again from scratch.

A failed erasure that cannot be completed still owes the subject an answer within the
deadline: tell the host's privacy team, not just engineering.

## A job does not move

Symptoms: a job stays `running`, and its deadline gets closer.

1. `tabula-admin jobs show <job>` and look at the tasks that are not done:
   - `queued` with `"held": true`: it waits for a lower erase level. Look at the lowest level
     that is not done.
   - `queued` and not held: no worker claims its class. Check that a worker serves that class
     (`svc.<section>` for a remote section, see `tabula-admin sections list`) and that its
     `max_task_cost` admits the task.
   - `leased` with attempts rising: the task keeps losing its lease, see
     [Leases lost](#leases-lost).
   - Deferred tasks: the dashboard's *Deferrals by section* shows a source that keeps answering
     `NotReady`. The task fails once the wait would pass the job's deadline.
2. The host can extend a deadline once, within the legal limit, with
   `JobStore::extend_deadline`. Use it only with a reason the subject is told.
3. `tabula-admin jobs cancel <job>` stops an export. Erasures cannot be cancelled.

## Leases lost

Symptoms: *Leases lost* above zero for more than a few minutes.

A worker held a task longer than its lease without heartbeating: the process was paused (CPU
throttling, a stop-the-world pause, a node under memory pressure) or the database could not be
reached. The task is run again elsewhere, so this costs time, not correctness. Check the
workers' CPU limits and Postgres latency. If tasks are just long, raise the lease
(`tasks.lease` for remote workers, the worker profile's `lease` when embedded); heartbeats run
at a third of it.

## Failed attempts for one section

Symptoms: *Failed attempts* or *Processor API requests* with a `5xx` or `4xx` status class for
one section.

Transient failures are retried with backoff until attempts run out; only then does the job
fail. A processor API that rate-limits shows on *Processor API latency* as rate-limit wait.
Lower the section's rate in the host's configuration rather than raising attempts. A section
whose source is down for longer than the retry window will fail its jobs. Retry them once the
source is back.

## A remote section went away

Symptoms: jobs fail with a message naming a gone section, or `tabula-admin sections list` shows
`gone_at` set.

A remote section is marked gone when it has not claimed or registered for
`engine.gone_after` (a day by default). After that, under `engine.gone = "fail"`, its tasks fail.
Under `"skip_exports"`, exports leave it out and erasures still fail, because skipping it would
report data as erased that may still exist. Bring the service back: it is live again on its
next registration. Then retry the failed jobs. A section the deployment no longer has also
needs its owner removed from `workers`.

## Key ring reload failed

Symptoms: *Key ring reloads* shows `failed`.

The process kept its previous ring, so nothing broke yet. The mounted Secret is unreadable or
invalid: check the Secret's keys and that `current` names a key in it. Do not point `current`
at a new key until every process reports `changed` (see
[Rotating](operations.md#rotating)).

## Webhooks given up

Symptoms: *Webhook deliveries* with outcome `given_up`.

The receiver was down for the whole retry window, or kept refusing deliveries (a wrong secret
returns 401). The last error of each delivery is in `tabula.event_retries`. Fix the receiver,
then replay from the host's side. A given-up event is not retried by itself. See
[Webhooks](operations.md#webhooks) for retention.

## Legal holds

When the controller decides data must be kept despite an erasure request (Art. 17(3)):

```text
tabula-admin holds place --tenant acme --subject <id> --basis legal_claims \
  --reason "pending lawsuit" [--section invoices] [--until 2031-01-01T00:00:00Z] [--ref CASE-12]
tabula-admin holds list --tenant acme --subject <id>
tabula-admin holds release <hold> --note "case closed"
```

Without `--section`, the hold keeps every section: an erasure planned under it fails
immediately and erases nothing. With sections, the erasure leaves those sections, and any
section erased after them, in place. The job's trail lists each one as `section.exempted`. A
hold on a section removed by a foreign-key cascade fails the erasure; hold its parent instead.
Holds only affect erasures planned after they are placed. Once a hold is released, the subject
needs a new erasure job to remove what it kept.

## Recipient notices

Rectifications, erasures and restrictions the host disclosed to others leave open notices
(Art. 19):

```text
tabula-admin notices pending --tenant acme [--limit 100] [--after <last notice>]
tabula-admin notices settle <notice> --outcome notified
tabula-admin notices settle <notice> --outcome impossible --note "partner dissolved"
```

A host that delivers notices by webhook (`notice.required`) settles them in code. Use the
command for notices sent by hand. An outcome other than `notified` needs a note on why.

## After a database restore

A restore brings back subjects erased since the backup was taken.

1. Place again any legal hold placed after the backup, before anything is queued. Planning
   records a hold's exemptions once, so a hold placed after the erasure is planned does not
   protect its data.
2. Run `tabula_runtime::reapply_erasures` with every subject the host holds. It queues an
   erasure for each one the erasure ledger names (this needs the ledger key, see the README's
   erasure ledger section).
3. Notices, rectifications and audit events recorded after the backup are lost. Reconcile
   them from the host's own records and from webhook receivers.

## Migrations

`tabula-server` migrates at startup unless `migrate = false`. To migrate ahead of a rollout, or
when startup migration is off, run `tabula-admin migrate`. Migrations are safe to run while
the previous release runs (see [Upgrading](operations.md#upgrading)).
