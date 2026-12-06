-- The wrapped data key an export's extract parts are sealed with, written once by its first plan
-- to complete and handed out with every later claim. NULL for erasures and for exports planned
-- before parts were sealed, whose parts are plaintext.
ALTER TABLE tabula.jobs ADD COLUMN part_key_id TEXT;
ALTER TABLE tabula.jobs ADD COLUMN part_key BYTEA;
ALTER TABLE tabula.jobs ADD CONSTRAINT jobs_part_key_whole
    CHECK ((part_key_id IS NULL) = (part_key IS NULL));
