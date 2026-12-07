-- Checks every row against the constraint 0020 added NOT VALID. Validation takes a lock that
-- blocks neither reads nor writes, and runs apart from 0020, whose exclusive lock is gone by now.
ALTER TABLE tabula.artifacts VALIDATE CONSTRAINT artifacts_format;
