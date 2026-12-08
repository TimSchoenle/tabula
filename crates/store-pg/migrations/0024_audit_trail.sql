-- The audit trail (`tabula_core::AuditStore`): one row per change the engine made for a request,
-- appended by triggers in the transaction that makes the change, so no write path can skip it.
-- Rows name sections, counts, times and ids, never a subject identifier or row data, and carry
-- no foreign key: the trail outlives the jobs, parts and artifacts it describes, until the host
-- sweeps it (`sweep_audit`). Times are the row's own timestamps, which the store sets from the
-- clock it is given.
CREATE TABLE tabula.job_events (
    seq       BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id TEXT        NOT NULL,
    job_id    UUID        NOT NULL,
    at        TIMESTAMPTZ NOT NULL,
    action    TEXT        NOT NULL CHECK (action IN (
        'job.created', 'job.status', 'job.deadline_extended', 'part.recorded', 'section.erased',
        'section.verified', 'task.failed', 'artifact.created', 'artifact.downloaded',
        'artifact.purged')),
    detail    JSONB       NOT NULL
);

CREATE INDEX job_events_job_idx ON tabula.job_events (job_id, seq);
CREATE INDEX job_events_at_idx ON tabula.job_events (at);

CREATE FUNCTION tabula.audit_job() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.id, NEW.created_at, 'job.created', jsonb_build_object(
            -- No external_ref: it is host text that may name the subject, and the trail outlives
            -- erasure.
            'kind', NEW.kind, 'deadline', NEW.deadline, 'region', NEW.region));
        RETURN NULL;
    END IF;
    IF NEW.status IS DISTINCT FROM OLD.status THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.id, NEW.updated_at, 'job.status', jsonb_build_object(
            'from', OLD.status, 'to', NEW.status,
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

CREATE TRIGGER jobs_audit AFTER INSERT OR UPDATE ON tabula.jobs
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_job();

-- A part is recorded before its extract task is marked done, so it is audited with the task, at
-- the task's completion time.
CREATE FUNCTION tabula.audit_task() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    part RECORD;
BEGIN
    IF NEW.status IS NOT DISTINCT FROM OLD.status THEN
        RETURN NULL;
    END IF;
    IF NEW.status = 'done' AND NEW.phase = 'extract' THEN
        SELECT p.rows, p.bytes INTO part FROM tabula.parts p WHERE p.task_id = NEW.id;
        IF FOUND THEN
            INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
            VALUES (NEW.tenant_id, NEW.job_id, NEW.updated_at, 'part.recorded',
                    jsonb_build_object('section', NEW.section, 'seq', NEW.seq,
                                       'rows', part.rows, 'bytes', part.bytes));
        END IF;
    ELSIF NEW.status = 'done' AND NEW.phase = 'erase' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.job_id, NEW.updated_at, 'section.erased',
                jsonb_build_object('section', NEW.section, 'seq', NEW.seq));
    ELSIF NEW.status = 'done' AND NEW.phase = 'section_verify' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.job_id, NEW.updated_at, 'section.verified',
                jsonb_build_object('section', NEW.section));
    ELSIF NEW.status = 'failed' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.job_id, NEW.updated_at, 'task.failed',
                jsonb_build_object('phase', NEW.phase, 'section', NEW.section,
                                   'error', NEW.last_error));
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER tasks_audit AFTER UPDATE OF status ON tabula.tasks
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_task();

CREATE FUNCTION tabula.audit_artifact() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.job_id, NEW.created_at, 'artifact.created', jsonb_build_object(
            'artifact', NEW.id, 'volume', NEW.volume, 'bytes', NEW.bytes,
            'expires_at', NEW.expires_at));
        RETURN NULL;
    END IF;
    IF NEW.downloads > OLD.downloads THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        -- redeem_ticket sets tabula.download_at for its transaction: last_download_at is the
        -- maximum over concurrent redemptions, not this one's time.
        VALUES (NEW.tenant_id, NEW.job_id,
                COALESCE(NULLIF(current_setting('tabula.download_at', true), '')::timestamptz,
                         NEW.last_download_at),
                'artifact.downloaded',
                jsonb_build_object('artifact', NEW.id, 'volume', NEW.volume,
                                   'downloads', NEW.downloads));
    END IF;
    IF OLD.purged_at IS NULL AND NEW.purged_at IS NOT NULL THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NEW.job_id, NEW.purged_at, 'artifact.purged',
                jsonb_build_object('artifact', NEW.id, 'volume', NEW.volume,
                                   'reason', NEW.purge_reason));
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER artifacts_audit AFTER INSERT OR UPDATE ON tabula.artifacts
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_artifact();
