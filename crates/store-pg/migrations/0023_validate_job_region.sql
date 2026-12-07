-- Checks every row against the constraint 0022 added NOT VALID. Validation takes a lock that
-- blocks neither reads nor writes, and runs apart from 0022, whose exclusive lock is gone by now.
ALTER TABLE tabula.jobs VALIDATE CONSTRAINT jobs_region;
