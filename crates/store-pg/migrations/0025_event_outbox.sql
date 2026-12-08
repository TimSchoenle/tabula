-- The audit trail as an outbox of job events (`tabula_core::EventOutbox`).
--
-- `txn` is the writing transaction's id. A consumer reads events ordered by (txn, seq) and only
-- those whose transaction is older than every transaction still running: `seq` alone is handed
-- out before commit, so a transaction that commits late would leave a gap a cursor had already
-- passed. No transaction older than the oldest running one can still write, so the events it
-- reads are final. `job_events` is new in this release, so rewriting it to add the column is
-- cheap.
ALTER TABLE tabula.job_events
    ADD COLUMN txn BIGINT NOT NULL DEFAULT (pg_current_xact_id()::text::bigint);

CREATE INDEX job_events_txn_idx ON tabula.job_events (txn, seq);

-- A status change also names the job's kind, so an outbox consumer can tell an export that is
-- ready from an erasure that completed after the job's own rows are gone.
CREATE OR REPLACE FUNCTION tabula.audit_job() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.id, NEW.created_at, 'job.created', jsonb_build_object(
            'kind', NEW.kind, 'external_ref', NEW.external_ref, 'deadline', NEW.deadline,
            'region', NEW.region));
        RETURN NULL;
    END IF;
    IF NEW.status IS DISTINCT FROM OLD.status THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.id, NEW.updated_at, 'job.status', jsonb_build_object(
            'kind', NEW.kind, 'from', OLD.status, 'to', NEW.status,
            'error', CASE WHEN NEW.status = 'failed' THEN NEW.error END));
    END IF;
    IF OLD.deadline_extended_at IS NULL AND NEW.deadline_extended_at IS NOT NULL THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.id, NEW.deadline_extended_at, 'job.deadline_extended',
                jsonb_build_object('deadline', NEW.deadline, 'original', NEW.original_deadline,
                                   'reason', NEW.extension_reason));
    END IF;
    RETURN NULL;
END
$$;

-- Wakes consumers waiting in `wait_for_events`; delivered when the writing transaction commits.
CREATE FUNCTION tabula.notify_events() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('tabula_events', '');
    RETURN NULL;
END
$$;

CREATE TRIGGER job_events_notify AFTER INSERT ON tabula.job_events
    FOR EACH STATEMENT EXECUTE FUNCTION tabula.notify_events();

-- One cursor per consumer: the position of the last event it moved past.
CREATE TABLE tabula.event_cursors (
    endpoint TEXT   PRIMARY KEY CHECK (endpoint ~ '^[a-z0-9_-]{1,64}$'),
    txn      BIGINT NOT NULL,
    seq      BIGINT NOT NULL
);

-- Deliveries that failed: retried at `retry_at`, or given up on when it is NULL. Swept with the
-- event they deliver.
CREATE TABLE tabula.event_retries (
    endpoint   TEXT        NOT NULL REFERENCES tabula.event_cursors (endpoint) ON DELETE CASCADE,
    seq        BIGINT      NOT NULL REFERENCES tabula.job_events (seq) ON DELETE CASCADE,
    attempts   INTEGER     NOT NULL CHECK (attempts >= 1),
    retry_at   TIMESTAMPTZ,
    last_error TEXT        NOT NULL,
    PRIMARY KEY (endpoint, seq)
);

CREATE INDEX event_retries_due_idx ON tabula.event_retries (endpoint, retry_at)
    WHERE retry_at IS NOT NULL;
CREATE INDEX event_retries_seq_idx ON tabula.event_retries (seq);
