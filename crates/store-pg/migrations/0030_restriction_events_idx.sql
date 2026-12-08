-- no-transaction
-- A restriction's own trail (`AuditStore::restriction_audit`), built without blocking writes to
-- `tabula.job_events`. One statement only, as in 0029. A build that fails leaves an invalid index
-- behind and this migration unapplied; drop it
-- (`DROP INDEX CONCURRENTLY tabula.job_events_restriction_idx`) before migrating again.
CREATE INDEX CONCURRENTLY job_events_restriction_idx
    ON tabula.job_events ((detail->>'restriction'), seq)
    WHERE job_id IS NULL;
