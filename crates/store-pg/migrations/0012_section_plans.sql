-- An export's plan fans out one `section_plan` task per exported section, each in the section's
-- class, so a section plans on the workers that run it. Its slot is unique per section, as an
-- extract's is, so a retried plan cannot enqueue a section twice.
ALTER TABLE tabula.tasks DROP CONSTRAINT tasks_phase_check;
ALTER TABLE tabula.tasks ADD CONSTRAINT tasks_phase_check
    CHECK (phase IN ('plan', 'section_plan', 'extract', 'assemble', 'erase', 'verify', 'deliver',
                     'finalize'));

DROP INDEX tabula.tasks_fanout_idx;
CREATE UNIQUE INDEX tasks_fanout_idx ON tabula.tasks (job_id, phase, section, seq)
    WHERE phase IN ('section_plan', 'extract', 'erase');
