-- The region the host tagged a job with (`NewJob::region`), which a `Residency` placement maps to
-- the stores that may hold the job's blobs. NULL for a job without one, and for every earlier job.
-- A worker of the previous release ignores the column and places a tagged job by its own policy,
-- so tag jobs with regions only once every worker runs this release.
-- The check is added NOT VALID, so adding it scans no rows under this statement's exclusive lock;
-- 0023 validates it without blocking writes.
ALTER TABLE tabula.jobs
    ADD COLUMN region TEXT,
    ADD CONSTRAINT jobs_region CHECK (region ~ '^[a-z0-9][a-z0-9_-]{0,31}$') NOT VALID;
