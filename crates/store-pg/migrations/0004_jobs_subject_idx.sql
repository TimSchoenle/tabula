-- A subject's jobs, newest first, and the one-active-job check behind job creation.
CREATE INDEX jobs_subject_idx ON tabula.jobs (subject_ref, kind, created_at DESC, id DESC)
    WHERE subject_ref IS NOT NULL;
