-- The erasure ledger: one row per erased subject, named by a keyed digest of its tenant and id
-- (`LedgerKey::digest`), so an erasure can be applied again after a restore brings the subject
-- back. The row names no person without the host's key. A copy is kept in the blob store, which a
-- database restore does not roll back.
CREATE TABLE tabula.erasure_ledger (
    tenant_id      TEXT        NOT NULL CHECK (tenant_id ~ '^[a-z0-9._-]{1,64}$'),
    subject_digest TEXT        NOT NULL CHECK (subject_digest ~ '^[0-9a-f]{64}$'),
    job_id         UUID        NOT NULL,
    erased_at      TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, subject_digest)
);
CREATE INDEX erasure_ledger_erased_at_idx
    ON tabula.erasure_ledger (erased_at, tenant_id, subject_digest);

-- Art. 12(3) GDPR: the deadline may be extended once, by at most two further months, with the
-- reason told to the subject. The original deadline is kept to bound the extension. The checks
-- are added NOT VALID, so adding them scans no rows under this statement's exclusive lock; 0016
-- validates them and 0017 builds the deadline index, neither blocking writes.
ALTER TABLE tabula.jobs
    ADD COLUMN original_deadline    TIMESTAMPTZ,
    ADD COLUMN deadline_extended_at TIMESTAMPTZ,
    ADD COLUMN extension_reason     TEXT,
    ADD CONSTRAINT jobs_extension_reason_length
        CHECK (char_length(extension_reason) BETWEEN 1 AND 512) NOT VALID,
    ADD CONSTRAINT jobs_extension_complete CHECK (
        (deadline_extended_at IS NULL) = (extension_reason IS NULL)
        AND (deadline_extended_at IS NULL) = (original_deadline IS NULL)
    ) NOT VALID;
