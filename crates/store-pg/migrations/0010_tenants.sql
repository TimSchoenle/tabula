-- Every row belongs to a tenant. A subject is (tenant_id, subject_ref): nothing keyed by subject
-- matches across tenants. Rows that exist already belong to the default tenant; the column
-- default is dropped afterwards so every insert names its tenant.

ALTER TABLE tabula.jobs
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default'
        CHECK (tenant_id ~ '^[a-z0-9._-]{1,64}$'),
    -- The target of the child tables' (job_id, tenant_id) keys, so a child row cannot name a
    -- tenant other than its job's.
    ADD CONSTRAINT jobs_id_tenant_key UNIQUE (id, tenant_id);
ALTER TABLE tabula.jobs ALTER COLUMN tenant_id DROP DEFAULT;

ALTER TABLE tabula.tasks ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE tabula.tasks ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE tabula.tasks
    ADD CONSTRAINT tasks_job_tenant_fkey FOREIGN KEY (job_id, tenant_id)
        REFERENCES tabula.jobs (id, tenant_id) ON DELETE CASCADE;

ALTER TABLE tabula.parts ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE tabula.parts ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE tabula.parts
    ADD CONSTRAINT parts_job_tenant_fkey FOREIGN KEY (job_id, tenant_id)
        REFERENCES tabula.jobs (id, tenant_id) ON DELETE CASCADE;

ALTER TABLE tabula.artifacts
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default',
    ADD CONSTRAINT artifacts_id_tenant_key UNIQUE (id, tenant_id);
ALTER TABLE tabula.artifacts ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE tabula.artifacts
    ADD CONSTRAINT artifacts_job_tenant_fkey FOREIGN KEY (job_id, tenant_id)
        REFERENCES tabula.jobs (id, tenant_id) ON DELETE CASCADE;

ALTER TABLE tabula.download_tickets ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default';
ALTER TABLE tabula.download_tickets ALTER COLUMN tenant_id DROP DEFAULT;
ALTER TABLE tabula.download_tickets
    ADD CONSTRAINT download_tickets_artifact_tenant_fkey FOREIGN KEY (artifact_id, tenant_id)
        REFERENCES tabula.artifacts (id, tenant_id) ON DELETE CASCADE;
CREATE INDEX download_tickets_subject_idx ON tabula.download_tickets (tenant_id, subject_ref);

ALTER TABLE tabula.processing_restrictions
    ADD COLUMN tenant_id TEXT NOT NULL DEFAULT 'default'
        CHECK (tenant_id ~ '^[a-z0-9._-]{1,64}$');
ALTER TABLE tabula.processing_restrictions ALTER COLUMN tenant_id DROP DEFAULT;

-- Subject-keyed indexes lead with the tenant.
DROP INDEX tabula.jobs_subject_idx;
CREATE INDEX jobs_subject_idx ON tabula.jobs (tenant_id, subject_ref, kind, created_at DESC, id DESC)
    WHERE subject_ref IS NOT NULL;
DROP INDEX tabula.jobs_external_ref_idx;
CREATE INDEX jobs_external_ref_idx
    ON tabula.jobs (tenant_id, external_ref, kind, created_at DESC, id DESC);

DROP INDEX tabula.processing_restrictions_active_idx;
CREATE UNIQUE INDEX processing_restrictions_active_idx
    ON tabula.processing_restrictions (tenant_id, purpose, subject_ref)
    WHERE lifted_at IS NULL;
DROP INDEX tabula.processing_restrictions_subject_idx;
CREATE INDEX processing_restrictions_subject_idx
    ON tabula.processing_restrictions (tenant_id, subject_ref, since DESC);
