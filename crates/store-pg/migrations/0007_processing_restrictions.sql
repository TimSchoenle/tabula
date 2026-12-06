-- Processing restrictions (GDPR Art. 18) and objections (Art. 21): which purposes a subject's
-- data may no longer be used for. Hosts join this table at every processing site, so the
-- partial index below is the one each of those anti-joins uses.
CREATE TABLE tabula.processing_restrictions (
    id UUID PRIMARY KEY,
    subject_ref TEXT NOT NULL CHECK (length(subject_ref) BETWEEN 1 AND 256),
    -- Host-defined; validated by the engine's `Purpose`, repeated here so no writer can bypass it.
    purpose TEXT NOT NULL CHECK (purpose ~ '^[a-z0-9_-]+(\.[a-z0-9_-]+)*$' AND length(purpose) <= 64),
    basis TEXT NOT NULL CHECK (basis IN ('restriction', 'objection')),
    since TIMESTAMPTZ NOT NULL,
    lifted_at TIMESTAMPTZ,
    -- A lift announced to the subject and not yet in effect; the row stays in force until then.
    lift_due_at TIMESTAMPTZ,
    lift_note TEXT CHECK (lift_note IS NULL OR length(lift_note) BETWEEN 1 AND 2000),
    external_ref TEXT CHECK (external_ref IS NULL OR length(external_ref) <= 256),
    -- A lift, scheduled or done, is recorded with its reason.
    CHECK (lifted_at IS NULL OR lift_note IS NOT NULL),
    CHECK (lift_due_at IS NULL OR lift_note IS NOT NULL),
    CHECK (lifted_at IS NULL OR lifted_at >= since)
);

-- At most one restriction in force per subject and purpose; also what every enforcement
-- anti-join (`purpose = $1 AND subject_ref = …`) is served by.
CREATE UNIQUE INDEX processing_restrictions_active_idx
    ON tabula.processing_restrictions (purpose, subject_ref)
    WHERE lifted_at IS NULL;

-- What the due-lift pass scans.
CREATE INDEX processing_restrictions_lift_due_idx
    ON tabula.processing_restrictions (lift_due_at)
    WHERE lifted_at IS NULL AND lift_due_at IS NOT NULL;

-- A subject's own history, newest first.
CREATE INDEX processing_restrictions_subject_idx
    ON tabula.processing_restrictions (subject_ref, since DESC);
