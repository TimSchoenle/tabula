-- Checks every row of the audit trail against the action check 0032 added NOT VALID.
-- Validation takes a lock that lets reads and writes go on.
ALTER TABLE tabula.job_events VALIDATE CONSTRAINT job_events_action_check;
