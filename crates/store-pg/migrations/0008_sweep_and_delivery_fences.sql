-- Set when a worker starts deleting an ended job's working blobs, under the job's row lock. From
-- then on the parts may be incomplete, so the job is never resumed from them, even if the delete
-- fails and is retried.
ALTER TABLE tabula.jobs ADD COLUMN blob_sweep_begun BOOLEAN NOT NULL DEFAULT false;

-- Jobs that already recorded a sweep had their blobs deleted.
UPDATE tabula.jobs SET blob_sweep_begun = true WHERE blob_sweeps > 0;

-- Until when a started blob sweep may still be deleting. A retry that re-plans the export waits
-- for it, or the sweep would delete the new parts under the same prefix. Cleared when the sweep
-- is recorded or deferred; a sweeper that died leaves it to expire.
ALTER TABLE tabula.jobs ADD COLUMN blob_sweep_until TIMESTAMPTZ;

-- Set when an export's artifacts are purged on request (erasure, withdrawal). Its delivery no
-- longer outlives the job: a leased delivery loses its lease, and none is retried or requeued.
ALTER TABLE tabula.jobs ADD COLUMN delivery_withdrawn BOOLEAN NOT NULL DEFAULT false;
