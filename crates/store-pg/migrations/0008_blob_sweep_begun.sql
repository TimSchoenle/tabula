-- Set when a worker starts deleting an ended job's working blobs, under the job's row lock. From
-- then on the parts may be incomplete, so the job is never resumed from them, even if the delete
-- fails and is retried.
ALTER TABLE dsr.jobs ADD COLUMN blob_sweep_begun BOOLEAN NOT NULL DEFAULT false;

-- Jobs that already recorded a sweep had their blobs deleted.
UPDATE dsr.jobs SET blob_sweep_begun = true WHERE blob_sweeps > 0;
