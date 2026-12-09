//! The section catalog, as [`PgJobStore`]'s [`SectionCatalog`] implementation (migration 0031).

use async_trait::async_trait;
use tabula_core::{
    CatalogEntry, Protocol, RegisterRefusal, Registration, SectionCatalog, SectionSpec, StoreError,
    apply_registration,
};
use time::OffsetDateTime;

use crate::{PgJobStore, backend, corrupt};

struct SectionRow {
    name: String,
    owner: String,
    spec: serde_json::Value,
    protocol_major: i64,
    protocol_minor: i64,
    sdk: String,
    registered_at: OffsetDateTime,
    last_seen: OffsetDateTime,
    gone_at: Option<OffsetDateTime>,
}

impl SectionRow {
    fn into_entry(self) -> Result<CatalogEntry, StoreError> {
        let spec: SectionSpec = serde_json::from_value(self.spec)
            .map_err(|err| corrupt(format!("section {}: {err}", self.name)))?;
        let number = |value: i64| {
            u32::try_from(value).map_err(|_| corrupt(format!("section {}: protocol", self.name)))
        };
        let protocol = Protocol::new(number(self.protocol_major)?, number(self.protocol_minor)?);
        let mut entry = CatalogEntry::new(
            Registration::new(spec, self.owner, protocol, self.sdk),
            self.registered_at,
        );
        entry.last_seen = self.last_seen;
        entry.gone_at = self.gone_at;
        Ok(entry)
    }
}

#[async_trait]
impl SectionCatalog for PgJobStore {
    async fn register(
        &self,
        registration: Registration,
        now: OffsetDateTime,
    ) -> Result<Result<CatalogEntry, RegisterRefusal>, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let name = registration.spec.name.clone();
        // Two first registrations of one section find no row to lock: the advisory lock orders
        // them, so the second sees the first's owner.
        sqlx::query!(
            "SELECT pg_advisory_xact_lock(hashtextextended('tabula.sections:' || $1, 0))",
            name,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let current = sqlx::query_as!(
            SectionRow,
            "SELECT name, owner, spec, protocol_major, protocol_minor, sdk, registered_at,
                    last_seen, gone_at
             FROM tabula.sections WHERE name = $1 FOR UPDATE",
            name,
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?
        .map(SectionRow::into_entry)
        .transpose()?;
        let entry = match apply_registration(current.as_ref(), registration, now) {
            Ok(entry) => entry,
            Err(refusal) => return Ok(Err(refusal)),
        };
        let spec = serde_json::to_value(&entry.spec).map_err(corrupt)?;
        sqlx::query!(
            "INSERT INTO tabula.sections
                 (name, version, owner, spec, protocol_major, protocol_minor, sdk, registered_at,
                  last_seen, gone_at)
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NULL)
             ON CONFLICT (name) DO UPDATE SET
                 version = EXCLUDED.version, spec = EXCLUDED.spec,
                 protocol_major = EXCLUDED.protocol_major,
                 protocol_minor = EXCLUDED.protocol_minor, sdk = EXCLUDED.sdk,
                 last_seen = EXCLUDED.last_seen, gone_at = NULL",
            name,
            i64::from(entry.spec.version),
            entry.owner,
            spec,
            i64::from(entry.protocol.major),
            i64::from(entry.protocol.minor),
            entry.sdk,
            entry.registered_at,
            entry.last_seen,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(Ok(entry))
    }

    async fn seen(&self, name: &str, owner: &str, now: OffsetDateTime) -> Result<bool, StoreError> {
        let updated = sqlx::query!(
            "UPDATE tabula.sections
             SET last_seen = GREATEST(last_seen, $3), gone_at = NULL
             WHERE name = $1 AND owner = $2",
            name,
            owner,
            now,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(updated.rows_affected() > 0)
    }

    async fn sections(&self) -> Result<Vec<CatalogEntry>, StoreError> {
        sqlx::query_as!(
            SectionRow,
            "SELECT name, owner, spec, protocol_major, protocol_minor, sdk, registered_at,
                    last_seen, gone_at
             FROM tabula.sections ORDER BY name",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?
        .into_iter()
        .map(SectionRow::into_entry)
        .collect()
    }

    async fn mark_gone(
        &self,
        unseen_since: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<Vec<String>, StoreError> {
        let mut names = sqlx::query_scalar!(
            "UPDATE tabula.sections SET gone_at = $2
             WHERE gone_at IS NULL AND last_seen < $1
             RETURNING name",
            unseen_since,
            now,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        names.sort();
        Ok(names)
    }
}
