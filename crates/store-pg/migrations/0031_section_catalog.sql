-- The persisted section registry (`tabula_core::SectionCatalog`): the sections remote services
-- serve, as they registered them. A new table, so nothing running reads it yet.
--
-- `spec` holds the section's description and policies as `tabula_core::SectionSpec` serializes
-- them; `version` repeats the spec's version so the registration rule can lock and compare it.
CREATE TABLE tabula.sections (
    name TEXT PRIMARY KEY CHECK (name ~ '^[a-z0-9_]{1,60}$'),
    version BIGINT NOT NULL CHECK (version BETWEEN 0 AND 4294967295),
    owner TEXT NOT NULL CHECK (owner <> ''),
    spec JSONB NOT NULL,
    protocol_major BIGINT NOT NULL CHECK (protocol_major BETWEEN 0 AND 4294967295),
    protocol_minor BIGINT NOT NULL CHECK (protocol_minor BETWEEN 0 AND 4294967295),
    sdk TEXT NOT NULL,
    registered_at TIMESTAMPTZ NOT NULL,
    last_seen TIMESTAMPTZ NOT NULL,
    gone_at TIMESTAMPTZ
);
