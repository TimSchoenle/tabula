-- Sweeps of an ended job's working blobs; the store stops listing a job once it reaches the
-- engine's `BLOB_SWEEPS`.
ALTER TABLE tabula.jobs ADD COLUMN blob_sweeps INTEGER NOT NULL DEFAULT 0 CHECK (blob_sweeps >= 0);

CREATE INDEX jobs_blob_sweep_idx ON tabula.jobs (finished_at)
    WHERE finished_at IS NOT NULL AND blob_sweeps < 2;
