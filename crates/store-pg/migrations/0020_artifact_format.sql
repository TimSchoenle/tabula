-- How each volume is packaged (`DeliveryFormat`): `sealed` volumes are opened and streamed by the
-- host, `aes_zip` ones are AE-2 encrypted ZIPs the blob store can serve directly, and their
-- `wrapped_key` holds the wrapped password instead of a data key. Every earlier row is sealed, as
-- is anything a worker of the previous release inserts during a rolling deploy.
-- The check is added NOT VALID, so adding it scans no rows under this statement's exclusive lock;
-- 0021 validates it without blocking writes.
ALTER TABLE tabula.artifacts
    ADD COLUMN format TEXT NOT NULL DEFAULT 'sealed',
    ADD CONSTRAINT artifacts_format CHECK (format IN ('sealed', 'aes_zip')) NOT VALID;
