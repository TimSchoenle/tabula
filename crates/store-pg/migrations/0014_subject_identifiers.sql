-- The subject's identifiers per namespace (`SubjectIdentifiers`), for sections that key their data
-- by something other than the subject ref. Personal data: cleared with `subject_ref` when the
-- subject is erased.
ALTER TABLE tabula.jobs
    ADD COLUMN subject_identifiers JSONB NOT NULL DEFAULT '{}'::jsonb
        CHECK (jsonb_typeof(subject_identifiers) = 'object');
