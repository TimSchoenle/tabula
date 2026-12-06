-- An erasure's last phase, and the erase levels: a task above level 0 is held until every task of
-- the levels below it is done, and the claim never takes a held task.
ALTER TABLE tabula.tasks DROP CONSTRAINT tasks_phase_check;
ALTER TABLE tabula.tasks ADD CONSTRAINT tasks_phase_check
    CHECK (phase IN ('plan', 'extract', 'assemble', 'erase', 'verify', 'deliver', 'finalize'));

ALTER TABLE tabula.tasks ADD COLUMN level INTEGER NOT NULL DEFAULT 0 CHECK (level >= 0);
ALTER TABLE tabula.tasks ADD COLUMN held BOOLEAN NOT NULL DEFAULT false;

DROP INDEX tabula.tasks_singleton_idx;
CREATE UNIQUE INDEX tasks_singleton_idx ON tabula.tasks (job_id, phase)
    WHERE phase IN ('plan', 'assemble', 'verify', 'deliver', 'finalize');

DROP INDEX tabula.tasks_queue_idx;
CREATE INDEX tasks_queue_idx ON tabula.tasks (class, priority, deadline NULLS LAST, id)
    WHERE status = 'queued' AND NOT held;
