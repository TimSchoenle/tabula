-- Checks every row against the constraints 0018 added NOT VALID. Validation takes a lock that
-- blocks neither reads nor writes, and runs apart from 0018, whose exclusive lock is gone by now.
ALTER TABLE tabula.parts VALIDATE CONSTRAINT parts_store_id;
ALTER TABLE tabula.artifacts VALIDATE CONSTRAINT artifacts_store_id;
