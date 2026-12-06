CREATE SCHEMA IF NOT EXISTS tabula;

CREATE TABLE tabula.jobs (
    id              UUID PRIMARY KEY,
    kind            TEXT NOT NULL CHECK (kind IN ('export', 'erase')),
    subject_ref     TEXT,
    external_ref    TEXT NOT NULL,
    status          TEXT NOT NULL CHECK (status IN ('queued', 'running', 'succeeded', 'failed', 'cancelled')),
    priority        INTEGER NOT NULL DEFAULT 0,
    deadline        TIMESTAMPTZ,
    as_of           TIMESTAMPTZ NOT NULL,
    options         JSONB NOT NULL DEFAULT '{}'::jsonb,
    tasks_total     BIGINT NOT NULL DEFAULT 0 CHECK (tasks_total >= 0),
    tasks_done      BIGINT NOT NULL DEFAULT 0 CHECK (tasks_done >= 0),
    -- Tasks in status 'leased'. The claim checks the per-job cap against this column of the row
    -- it locks, so concurrent claims cannot both pass a stale count.
    in_flight       INTEGER NOT NULL DEFAULT 0 CHECK (in_flight >= 0),
    singleton_class TEXT NOT NULL,
    max_attempts    INTEGER NOT NULL CHECK (max_attempts >= 1),
    error           TEXT,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at     TIMESTAMPTZ,
    CHECK (tasks_done <= tasks_total)
);

CREATE TABLE tabula.tasks (
    id                UUID PRIMARY KEY,
    job_id            UUID NOT NULL REFERENCES tabula.jobs (id) ON DELETE CASCADE,
    phase             TEXT NOT NULL CHECK (phase IN ('plan', 'extract', 'assemble', 'erase', 'verify', 'deliver')),
    class             TEXT NOT NULL,
    section           TEXT,
    partition         JSONB,
    seq               INTEGER NOT NULL DEFAULT 0 CHECK (seq >= 0),
    cost              BIGINT NOT NULL DEFAULT 0 CHECK (cost >= 0),
    status            TEXT NOT NULL CHECK (status IN ('queued', 'leased', 'done', 'failed', 'cancelled')),
    attempts          INTEGER NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    max_attempts      INTEGER NOT NULL CHECK (max_attempts >= 1),
    available_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    priority          INTEGER NOT NULL DEFAULT 0,
    deadline          TIMESTAMPTZ,
    lease_owner       TEXT,
    lease_id          UUID,
    lease_expires_at  TIMESTAMPTZ,
    last_error        TEXT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK ((status = 'leased') = (lease_owner IS NOT NULL AND lease_id IS NOT NULL AND lease_expires_at IS NOT NULL))
);

-- A second singleton or a second fan-out part for the same slot is a conflict, not a duplicate
-- task: the store's inserts name these indexes as their ON CONFLICT target.
CREATE UNIQUE INDEX tasks_singleton_idx ON tabula.tasks (job_id, phase)
    WHERE phase IN ('plan', 'assemble', 'verify', 'deliver');
CREATE UNIQUE INDEX tasks_fanout_idx ON tabula.tasks (job_id, phase, section, seq)
    WHERE phase IN ('extract', 'erase');
CREATE INDEX tasks_queue_idx ON tabula.tasks (class, priority, deadline NULLS LAST, id)
    WHERE status = 'queued';
CREATE INDEX tasks_lease_idx ON tabula.tasks (lease_expires_at) WHERE status = 'leased';
CREATE INDEX tasks_job_idx ON tabula.tasks (job_id, phase);

CREATE TABLE tabula.parts (
    task_id   UUID PRIMARY KEY REFERENCES tabula.tasks (id) ON DELETE CASCADE,
    job_id    UUID NOT NULL REFERENCES tabula.jobs (id) ON DELETE CASCADE,
    blob_key  TEXT NOT NULL,
    sha256    TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    rows      BIGINT NOT NULL CHECK (rows >= 0),
    bytes     BIGINT NOT NULL CHECK (bytes >= 0)
);

CREATE INDEX parts_job_idx ON tabula.parts (job_id);
