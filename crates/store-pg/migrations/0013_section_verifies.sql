-- An erasure's verify fans out one `section_verify` task per section that must be empty, each in
-- the section's class, so the singleton phases call no section and an engine-only worker never
-- runs section code. Its slot is unique per section, as a section plan's is.
ALTER TABLE tabula.tasks DROP CONSTRAINT tasks_phase_check;
ALTER TABLE tabula.tasks ADD CONSTRAINT tasks_phase_check
    CHECK (phase IN ('plan', 'section_plan', 'extract', 'assemble', 'erase', 'verify',
                     'section_verify', 'deliver', 'finalize'));

DROP INDEX tabula.tasks_fanout_idx;
CREATE UNIQUE INDEX tasks_fanout_idx ON tabula.tasks (job_id, phase, section, seq)
    WHERE phase IN ('section_plan', 'extract', 'erase', 'section_verify');
