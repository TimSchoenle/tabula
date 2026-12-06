-- no-transaction
-- Open jobs by deadline, for `due_jobs`, built without blocking writes to `tabula.jobs`. One
-- statement only: Postgres runs several statements sent together as one transaction, which
-- CONCURRENTLY refuses. A build that fails leaves an invalid `jobs_due_idx` behind and this
-- migration unapplied; drop that index (`DROP INDEX CONCURRENTLY tabula.jobs_due_idx`) before
-- migrating again.
CREATE INDEX CONCURRENTLY jobs_due_idx ON tabula.jobs (deadline, id)
    WHERE deadline IS NOT NULL AND status IN ('queued', 'running');
