//! The section catalog of [`MemoryStore`].

use async_trait::async_trait;
use tabula_core::{
    CatalogEntry, RegisterRefusal, Registration, SectionCatalog, StoreError, apply_registration,
};
use time::OffsetDateTime;

use super::MemoryStore;

#[async_trait]
impl SectionCatalog for MemoryStore {
    async fn register(
        &self,
        registration: Registration,
        now: OffsetDateTime,
    ) -> Result<Result<CatalogEntry, RegisterRefusal>, StoreError> {
        let mut state = self.lock()?;
        let name = registration.spec.name.clone();
        let entry = match apply_registration(state.sections.get(&name), registration, now) {
            Ok(entry) => entry,
            Err(refusal) => return Ok(Err(refusal)),
        };
        state.sections.insert(name, entry.clone());
        Ok(Ok(entry))
    }

    async fn seen(&self, name: &str, owner: &str, now: OffsetDateTime) -> Result<bool, StoreError> {
        let mut state = self.lock()?;
        match state.sections.get_mut(name) {
            Some(entry) if entry.owner == owner => {
                entry.last_seen = entry.last_seen.max(now);
                entry.gone_at = None;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    async fn sections(&self) -> Result<Vec<CatalogEntry>, StoreError> {
        Ok(self.lock()?.sections.values().cloned().collect())
    }

    async fn mark_gone(
        &self,
        unseen_since: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<Vec<String>, StoreError> {
        let mut state = self.lock()?;
        let mut gone = Vec::new();
        for (name, entry) in &mut state.sections {
            if entry.is_live() && entry.last_seen < unseen_since {
                entry.gone_at = Some(now);
                gone.push(name.clone());
            }
        }
        Ok(gone)
    }
}
