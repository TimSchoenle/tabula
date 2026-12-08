-- Restrictions for services that cannot join `processing_restrictions`: a change feed
-- (`tabula_core::RestrictionFeed`) and the restriction's own audit trail, which also publishes
-- `restriction.changed` through the event outbox.
--
-- The feed orders rows by (changed_txn, changed_seq), the transaction and sequence number of
-- their last change, and reads only rows whose transaction is older than every transaction still
-- running, as the event outbox does: a change committed late never lands behind a cursor that
-- already moved on. A row's position moves with each change, so the feed holds each
-- restriction's latest state once. `changed_at` is when the last change happened, by the clock
-- the store was given.
CREATE SEQUENCE tabula.restriction_changes_seq;

ALTER TABLE tabula.processing_restrictions
    ADD COLUMN changed_txn BIGINT NOT NULL DEFAULT (pg_current_xact_id()::text::bigint),
    ADD COLUMN changed_seq BIGINT NOT NULL DEFAULT nextval('tabula.restriction_changes_seq'),
    ADD COLUMN changed_at TIMESTAMPTZ;

UPDATE tabula.processing_restrictions SET changed_at = COALESCE(lifted_at, since);

ALTER TABLE tabula.processing_restrictions ALTER COLUMN changed_at SET NOT NULL;

CREATE INDEX processing_restrictions_changed_idx
    ON tabula.processing_restrictions (changed_txn, changed_seq);

-- Moves a row to the end of the feed when what the feed reports changes.
CREATE FUNCTION tabula.restriction_changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF ROW(NEW.basis, NEW.lifted_at, NEW.lift_due_at, NEW.lift_note)
       IS DISTINCT FROM ROW(OLD.basis, OLD.lifted_at, OLD.lift_due_at, OLD.lift_note) THEN
        NEW.changed_txn := pg_current_xact_id()::text::bigint;
        NEW.changed_seq := nextval('tabula.restriction_changes_seq');
    ELSE
        NEW.changed_txn := OLD.changed_txn;
        NEW.changed_seq := OLD.changed_seq;
        NEW.changed_at := OLD.changed_at;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER processing_restrictions_changed BEFORE UPDATE ON tabula.processing_restrictions
    FOR EACH ROW EXECUTE FUNCTION tabula.restriction_changed();

-- A restriction's events carry no job: they name the restriction and its purpose, never the
-- subject.
ALTER TABLE tabula.job_events ALTER COLUMN job_id DROP NOT NULL;

ALTER TABLE tabula.job_events DROP CONSTRAINT job_events_action_check;
ALTER TABLE tabula.job_events ADD CONSTRAINT job_events_action_check CHECK (action IN (
    'job.created', 'job.status', 'job.deadline_extended', 'part.recorded', 'section.erased',
    'section.verified', 'task.failed', 'artifact.created', 'artifact.downloaded',
    'artifact.purged', 'restriction.created', 'restriction.upgraded',
    'restriction.lift_scheduled', 'restriction.lifted'));

CREATE INDEX job_events_restriction_idx ON tabula.job_events ((detail->>'restriction'), seq)
    WHERE job_id IS NULL;

CREATE FUNCTION tabula.audit_restriction() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'INSERT' THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NULL, NEW.changed_at, 'restriction.created', jsonb_build_object(
            'restriction', NEW.id, 'purpose', NEW.purpose, 'basis', NEW.basis));
        RETURN NULL;
    END IF;
    IF NEW.basis IS DISTINCT FROM OLD.basis THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NULL, NEW.changed_at, 'restriction.upgraded', jsonb_build_object(
            'restriction', NEW.id, 'purpose', NEW.purpose, 'basis', NEW.basis));
    END IF;
    IF OLD.lift_due_at IS NULL AND NEW.lift_due_at IS NOT NULL THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NULL, NEW.changed_at, 'restriction.lift_scheduled',
                jsonb_build_object('restriction', NEW.id, 'purpose', NEW.purpose,
                                   'due', NEW.lift_due_at));
    END IF;
    IF OLD.lifted_at IS NULL AND NEW.lifted_at IS NOT NULL THEN
        INSERT INTO tabula.job_events (tenant_id, job_id, at, action, detail)
        VALUES (NEW.tenant_id, NULL, NEW.changed_at, 'restriction.lifted',
                jsonb_build_object('restriction', NEW.id, 'purpose', NEW.purpose));
    END IF;
    RETURN NULL;
END
$$;

CREATE TRIGGER processing_restrictions_audit AFTER INSERT OR UPDATE
    ON tabula.processing_restrictions
    FOR EACH ROW EXECUTE FUNCTION tabula.audit_restriction();
