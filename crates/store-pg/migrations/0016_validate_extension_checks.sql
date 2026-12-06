-- Checks every row against the constraints 0015 added NOT VALID. Validation takes a lock that
-- blocks neither reads nor writes, and runs apart from 0015, whose exclusive lock is gone by now.
ALTER TABLE tabula.jobs VALIDATE CONSTRAINT jobs_extension_reason_length;
ALTER TABLE tabula.jobs VALIDATE CONSTRAINT jobs_extension_complete;
