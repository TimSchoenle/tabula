-- Rectifications and recipient notices (`tabula_core::RectificationStore`), Art. 16 and 19 GDPR.
-- New tables, so nothing running reads them yet; the audit trail's action check gains their
-- events NOT VALID, and 0035 validates it.
--
-- A rectification names its subject and is deleted with it (`forget_subject`). A notice names
-- its recipient and its cause, never the subject, and carries no foreign key: it outlives the
-- rectification, job or restriction it is about.
CREATE TABLE tabula.rectifications (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL CHECK (tenant_id ~ '^[a-z0-9._-]{1,64}$'),
    subject_ref TEXT NOT NULL CHECK (length(subject_ref) BETWEEN 1 AND 256),
    sections TEXT[] NOT NULL CHECK (cardinality(sections) >= 1),
    note TEXT NOT NULL CHECK (length(note) BETWEEN 1 AND 2000),
    external_ref TEXT CHECK (external_ref IS NULL OR length(external_ref) <= 256),
    recorded_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX rectifications_subject_idx
    ON tabula.rectifications (tenant_id, subject_ref, recorded_at);

CREATE TABLE tabula.recipient_notices (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL CHECK (tenant_id ~ '^[a-z0-9._-]{1,64}$'),
    recipient TEXT NOT NULL CHECK (recipient ~ '^[a-z0-9_-]{1,64}$'),
    cause_kind TEXT NOT NULL CHECK (cause_kind IN ('rectification', 'erasure', 'restriction')),
    cause_id UUID NOT NULL,
    required_at TIMESTAMPTZ NOT NULL,
    settled_at TIMESTAMPTZ,
    outcome TEXT CHECK (outcome IN ('notified', 'impossible', 'disproportionate_effort')),
    settle_note TEXT CHECK (settle_note IS NULL OR length(settle_note) BETWEEN 1 AND 2000),
    UNIQUE (cause_kind, cause_id, recipient),
    CHECK ((settled_at IS NULL) = (outcome IS NULL)),
    CHECK (settled_at IS NULL OR settled_at >= required_at),
    -- A notice not sent records why.
    CHECK (outcome IS NULL OR outcome = 'notified' OR settle_note IS NOT NULL)
);

-- The open notices of a tenant, paged by id.
CREATE INDEX recipient_notices_open_idx ON tabula.recipient_notices (tenant_id, id)
    WHERE settled_at IS NULL;

ALTER TABLE tabula.job_events
    DROP CONSTRAINT job_events_action_check,
    ADD CONSTRAINT job_events_action_check CHECK (action IN (
    'job.created', 'job.status', 'job.deadline_extended', 'part.recorded', 'section.erased',
    'section.verified', 'task.failed', 'artifact.created', 'artifact.downloaded',
    'artifact.purged', 'restriction.created', 'restriction.upgraded',
    'restriction.lift_scheduled', 'restriction.lifted', 'section.exempted', 'hold.placed',
    'hold.released', 'rectification.recorded', 'notice.required', 'notice.settled')) NOT VALID;

-- Never the subject, the note or the reference.
CREATE FUNCTION tabula.audit_rectification() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
    VALUES (NEW.tenant_id, NULL, NEW.recorded_at, 'rectification.recorded', jsonb_build_object(
        'rectification', NEW.id, 'sections', to_jsonb(NEW.sections)));
    RETURN NULL;
END
$$;

CREATE TRIGGER rectifications_audit AFTER INSERT ON tabula.rectifications
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_rectification();

-- A notice about an erasure is in the job's trail too; the settle note is left out.
CREATE FUNCTION tabula.audit_notice() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    job UUID := CASE WHEN NEW.cause_kind = 'erasure' THEN NEW.cause_id END;
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, job, NEW.required_at, 'notice.required', jsonb_build_object(
            'notice', NEW.id, 'recipient', NEW.recipient,
            'cause', jsonb_build_object('kind', NEW.cause_kind, 'id', NEW.cause_id)));
        RETURN NULL;
    END IF;
    IF OLD.settled_at IS NULL AND NEW.settled_at IS NOT NULL THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, job, NEW.settled_at, 'notice.settled', jsonb_build_object(
            'notice', NEW.id, 'recipient', NEW.recipient, 'outcome', NEW.outcome));
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER recipient_notices_audit AFTER INSERT OR UPDATE ON tabula.recipient_notices
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_notice();
