-- no-transaction
-- Positions the restrictions 0026 found, a batch at a time, each batch committed on its own so
-- no row stays locked for long. Runs outside a transaction so that it may commit between
-- batches; one statement only, as Postgres runs several statements sent together as one
-- transaction. Rows written since 0026 are positioned already; an interrupted run is resumed by
-- migrating again.
DO $$
DECLARE
    last UUID := '00000000-0000-0000-0000-000000000000';
    batch UUID[];
BEGIN
    LOOP
        SELECT array_agg(id ORDER BY id) INTO batch
        FROM (SELECT id FROM tabula.processing_restrictions
              WHERE id > last ORDER BY id LIMIT 5000) AS next;
        EXIT WHEN batch IS NULL;
        -- The trigger assigns the position; the row keeps its own time.
        UPDATE tabula.processing_restrictions
        SET changed_at = COALESCE(lifted_at, since)
        WHERE id = ANY (batch) AND changed_seq IS NULL;
        last := batch[array_upper(batch, 1)];
        COMMIT;
    END LOOP;
END
$$;
