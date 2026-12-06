-- When an ended job's next blob sweep may run after a failed delete; NULL means it may run now.
ALTER TABLE tabula.jobs ADD COLUMN blob_sweep_retry_at TIMESTAMPTZ;
