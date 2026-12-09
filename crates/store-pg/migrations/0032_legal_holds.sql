-- Legal holds (`tabula_core::LegalHoldStore`): the exemptions from erasure Art. 17(3) GDPR
-- allows, and the sections each erasure left in place for them. New tables, so nothing running
-- reads them yet; the audit trail's action check gains their events NOT VALID, and 0033
-- validates it.
--
-- A hold names its subject and outlives the erasures it answers: `forget_subject` leaves it,
-- since it is the record of why data was kept. Rows are never deleted by the engine.
CREATE TABLE tabula.legal_holds (
    id UUID PRIMARY KEY,
    tenant_id TEXT NOT NULL CHECK (tenant_id ~ '^[a-z0-9._-]{1,64}$'),
    subject_ref TEXT NOT NULL CHECK (length(subject_ref) BETWEEN 1 AND 256),
    -- NULL keeps every section.
    sections TEXT[] CHECK (sections IS NULL OR cardinality(sections) >= 1),
    basis TEXT NOT NULL CHECK (basis IN (
        'freedom_of_expression', 'legal_obligation', 'public_health', 'archiving',
        'legal_claims')),
    reason TEXT NOT NULL CHECK (length(reason) BETWEEN 1 AND 2000),
    until TIMESTAMPTZ,
    external_ref TEXT CHECK (external_ref IS NULL OR length(external_ref) <= 256),
    placed_at TIMESTAMPTZ NOT NULL,
    released_at TIMESTAMPTZ,
    release_note TEXT CHECK (release_note IS NULL OR length(release_note) BETWEEN 1 AND 2000),
    CHECK (until IS NULL OR until > placed_at),
    CHECK ((released_at IS NULL) = (release_note IS NULL)),
    CHECK (released_at IS NULL OR released_at >= placed_at)
);

-- The holds an erasure plan reads: the unreleased ones of one subject.
CREATE INDEX legal_holds_subject_idx ON tabula.legal_holds (tenant_id, subject_ref, placed_at)
    WHERE released_at IS NULL;

CREATE TABLE tabula.erasure_exemptions (
    job_id UUID NOT NULL,
    tenant_id TEXT NOT NULL,
    section TEXT NOT NULL CHECK (section <> ''),
    hold_id UUID NOT NULL REFERENCES tabula.legal_holds (id),
    basis TEXT NOT NULL CHECK (basis IN (
        'freedom_of_expression', 'legal_obligation', 'public_health', 'archiving',
        'legal_claims')),
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (job_id, section),
    FOREIGN KEY (job_id, tenant_id) REFERENCES tabula.jobs (id, tenant_id) ON DELETE CASCADE
);

CREATE INDEX erasure_exemptions_hold_idx ON tabula.erasure_exemptions (hold_id);

ALTER TABLE tabula.job_events
    DROP CONSTRAINT job_events_action_check,
    ADD CONSTRAINT job_events_action_check CHECK (action IN (
    'job.created', 'job.status', 'job.deadline_extended', 'part.recorded', 'section.erased',
    'section.verified', 'task.failed', 'artifact.created', 'artifact.downloaded',
    'artifact.purged', 'restriction.created', 'restriction.upgraded',
    'restriction.lift_scheduled', 'restriction.lifted', 'section.exempted', 'hold.placed',
    'hold.released')) NOT VALID;

-- A hold's events carry no job and never its subject, reason or reference.
CREATE FUNCTION tabula.audit_legal_hold() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NULL, NEW.placed_at, 'hold.placed', jsonb_build_object(
            'hold', NEW.id, 'basis', NEW.basis, 'sections', to_jsonb(NEW.sections),
            'until', NEW.until));
        RETURN NULL;
    END IF;
    IF OLD.released_at IS NULL AND NEW.released_at IS NOT NULL THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NULL, NEW.released_at, 'hold.released',
                jsonb_build_object('hold', NEW.id));
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER legal_holds_audit AFTER INSERT OR UPDATE ON tabula.legal_holds
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_legal_hold();

CREATE FUNCTION tabula.audit_exemption() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
    VALUES (NEW.tenant_id, NEW.job_id, NEW.recorded_at, 'section.exempted', jsonb_build_object(
        'section', NEW.section, 'hold', NEW.hold_id, 'basis', NEW.basis));
    RETURN NULL;
END
$$;

CREATE TRIGGER erasure_exemptions_audit AFTER INSERT ON tabula.erasure_exemptions
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_exemption();
