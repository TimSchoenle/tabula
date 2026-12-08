-- no-transaction
-- The feed's order (`RestrictionFeed`), built without blocking writes. One statement only:
-- Postgres runs several statements sent together as one transaction, which CONCURRENTLY
-- refuses. A build that fails leaves an invalid index behind and this migration unapplied; drop
-- it (`DROP INDEX CONCURRENTLY tabula.processing_restrictions_changed_idx`) before migrating
-- again.
CREATE INDEX CONCURRENTLY processing_restrictions_changed_idx
    ON tabula.processing_restrictions (changed_txn, changed_seq);
