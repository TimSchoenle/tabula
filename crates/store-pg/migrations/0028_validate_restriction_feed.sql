-- Checks every row against the constraints 0026 added NOT VALID. Validation takes a lock that
-- lets reads and writes go on; the NOT NULL marks that follow are proven by the validated check
-- and scan nothing, so the exclusive lock they take is short.
ALTER TABLE tabula.job_events VALIDATE CONSTRAINT job_events_action_check;
ALTER TABLE tabula.processing_restrictions VALIDATE CONSTRAINT processing_restrictions_changed;
ALTER TABLE tabula.processing_restrictions
    ALTER COLUMN changed_txn SET NOT NULL,
    ALTER COLUMN changed_seq SET NOT NULL,
    ALTER COLUMN changed_at SET NOT NULL,
    DROP CONSTRAINT processing_restrictions_changed;
