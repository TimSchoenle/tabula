-- no-transaction
-- Ended jobs whose blobs are swept, by end time, for `prune_jobs`, built without blocking writes
-- to `tabula.jobs`. One statement only: Postgres runs several statements sent together as one
-- transaction, which CONCURRENTLY refuses. A build that fails leaves an invalid
-- `jobs_prune_idx` behind and this migration unapplied; drop that index
-- (`DROP INDEX CONCURRENTLY tabula.jobs_prune_idx`) before migrating again.
CREATE INDEX CONCURRENTLY jobs_prune_idx ON tabula.jobs (finished_at)
    WHERE finished_at IS NOT NULL AND blob_sweeps >= 2;
