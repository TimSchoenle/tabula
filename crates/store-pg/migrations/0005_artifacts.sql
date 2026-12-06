-- When an export's delivery finished; the job itself ends when its artifacts are recorded.
ALTER TABLE tabula.jobs ADD COLUMN delivered_at TIMESTAMPTZ;

CREATE TABLE tabula.artifacts (
    id                UUID PRIMARY KEY,
    job_id            UUID NOT NULL REFERENCES tabula.jobs (id) ON DELETE CASCADE,
    volume            INTEGER NOT NULL CHECK (volume >= 1),
    blob_key          TEXT NOT NULL,
    -- Cleared at the purge, which makes the sealed blob unreadable before it is deleted.
    wrapped_key       BYTEA,
    key_id            TEXT NOT NULL,
    sha256            TEXT NOT NULL CHECK (sha256 ~ '^[0-9a-f]{64}$'),
    bytes             BIGINT NOT NULL CHECK (bytes >= 0),
    created_at        TIMESTAMPTZ NOT NULL,
    expires_at        TIMESTAMPTZ NOT NULL,
    max_downloads     INTEGER NOT NULL CHECK (max_downloads >= 1),
    downloads         INTEGER NOT NULL DEFAULT 0 CHECK (downloads >= 0),
    first_download_at TIMESTAMPTZ,
    last_download_at  TIMESTAMPTZ,
    purged_at         TIMESTAMPTZ,
    purge_reason      TEXT CHECK (purge_reason IN ('expired', 'exhausted', 'requested')),
    -- A sweeper's claim on deleting the blob, and the fact that it did.
    purge_claim       UUID,
    purge_claim_until TIMESTAMPTZ,
    blob_deleted_at   TIMESTAMPTZ,
    UNIQUE (job_id, volume),
    CHECK (downloads <= max_downloads),
    CHECK ((purged_at IS NULL) = (wrapped_key IS NOT NULL)),
    CHECK ((purged_at IS NULL) = (purge_reason IS NULL)),
    CHECK (blob_deleted_at IS NULL OR purged_at IS NOT NULL)
);

-- What the sweeper still has to delete.
CREATE INDEX artifacts_unswept_idx ON tabula.artifacts (expires_at) WHERE blob_deleted_at IS NULL;
CREATE INDEX artifacts_blob_idx ON tabula.artifacts (blob_key);
CREATE INDEX parts_blob_idx ON tabula.parts (blob_key);

-- Download tickets, by digest only. A row is one unused ticket: redeeming deletes it.
CREATE TABLE tabula.download_tickets (
    digest      TEXT PRIMARY KEY,
    artifact_id UUID NOT NULL REFERENCES tabula.artifacts (id) ON DELETE CASCADE,
    subject_ref TEXT NOT NULL,
    expires_at  TIMESTAMPTZ NOT NULL
);

CREATE INDEX download_tickets_artifact_idx ON tabula.download_tickets (artifact_id);
CREATE INDEX download_tickets_expiry_idx ON tabula.download_tickets (expires_at);

-- The job behind each of a host's requests.
CREATE INDEX jobs_external_ref_idx ON tabula.jobs (external_ref, kind, created_at DESC, id DESC);
