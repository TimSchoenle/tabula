-- Which configured blob store holds each part and volume (`StoreId`). Every read, sweep and purge
-- goes to the recorded store, so a new placement policy never strands a blob written earlier.
-- Rows from before stores were named are in the default store; the default also covers a worker
-- of the previous release still inserting during a rolling deploy, which only knew that store.
-- The checks are added NOT VALID, so adding them scans no rows under this statement's exclusive
-- lock; 0019 validates them without blocking writes.
ALTER TABLE tabula.parts
    ADD COLUMN store TEXT NOT NULL DEFAULT 'default',
    ADD CONSTRAINT parts_store_id CHECK (store ~ '^[a-z0-9][a-z0-9_-]{0,63}$') NOT VALID;
ALTER TABLE tabula.artifacts
    ADD COLUMN store TEXT NOT NULL DEFAULT 'default',
    ADD CONSTRAINT artifacts_store_id CHECK (store ~ '^[a-z0-9][a-z0-9_-]{0,63}$') NOT VALID;
