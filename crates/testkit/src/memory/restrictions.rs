//! Processing restrictions for [`MemoryStore`]: the in-memory [`RestrictionStore`].

use std::any::Any;
use std::collections::BTreeMap;

use async_trait::async_trait;
use tabula_core::{
    NewRestriction, Purpose, Restriction, RestrictionBasis, RestrictionId, RestrictionStore,
    StoreError, StoreTx, SubjectRef, TenantId,
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{MemoryStore, corrupt};

/// Longest lift note stored, as `tabula-store-pg`'s column allows.
const MAX_NOTE: usize = 2000;

fn checked_note(note: &str) -> Result<&str, StoreError> {
    let note = note.trim();
    if note.is_empty() || note.len() > MAX_NOTE {
        return Err(corrupt("a lift note is 1 to 2000 bytes"));
    }
    Ok(note)
}

/// A transaction from [`MemoryStore`]'s [`RestrictionStore::begin`]. Its writes are staged and
/// apply together when it commits, and not at all when it is dropped. Reads inside it see its
/// own writes.
///
/// Postgres would lock a row a transaction writes until it ends. Here each staged row remembers
/// the committed row it was based on, and the commit refuses to apply if another transaction
/// changed that row since: the caller retries against the current state.
pub struct MemoryRestrictionTx {
    store: Uuid,
    staged: BTreeMap<RestrictionId, Staged>,
}

/// A row a transaction wrote, and the committed row it read first (`None` for a new one).
struct Staged {
    base: Option<Restriction>,
    row: Restriction,
}

impl std::fmt::Debug for MemoryRestrictionTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The rows name subjects and carry notes: only their number is shown.
        f.debug_struct("MemoryRestrictionTx")
            .field("staged", &self.staged.len())
            .finish_non_exhaustive()
    }
}

impl MemoryRestrictionTx {
    /// Stages `row`, keeping the committed row it was first based on.
    fn stage(&mut self, base: Option<Restriction>, row: Restriction) {
        let base = match self.staged.remove(&row.id) {
            Some(earlier) => earlier.base,
            None => base,
        };
        self.staged.insert(row.id, Staged { base, row });
    }
}

impl StoreTx for MemoryRestrictionTx {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

fn same_slot(r: &Restriction, subject: &SubjectRef, purpose: &Purpose) -> bool {
    r.is_active() && r.subject == *subject && r.purpose == *purpose
}

impl MemoryStore {
    fn own_restriction_tx<'a>(
        &self,
        tx: &'a mut dyn StoreTx,
    ) -> Result<&'a mut MemoryRestrictionTx, StoreError> {
        tx.as_any()
            .downcast_mut::<MemoryRestrictionTx>()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))
    }

    /// The restriction as the transaction sees it, its own write or else the committed row, and
    /// the committed row it is based on.
    fn staged_or_stored(
        &self,
        tx: &MemoryRestrictionTx,
        id: RestrictionId,
    ) -> Result<Option<(Option<Restriction>, Restriction)>, StoreError> {
        if let Some(staged) = tx.staged.get(&id) {
            return Ok(Some((staged.base.clone(), staged.row.clone())));
        }
        let stored = self.lock()?.restrictions.get(&id).cloned();
        Ok(stored.map(|row| (Some(row.clone()), row)))
    }
}

#[async_trait]
impl RestrictionStore for MemoryStore {
    async fn begin(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        Ok(Box::new(MemoryRestrictionTx {
            store: self.id,
            staged: BTreeMap::new(),
        }))
    }

    /// Applies the staged writes, or none of them. Where Postgres would make a second
    /// transaction wait for the first and then act on the row the first left, this store
    /// refuses the second's commit with [`StoreError::Backend`]: when a row it wrote changed
    /// since it read it, or when another restriction in force now holds the same purpose for the
    /// same subject. The caller retries against the current state.
    async fn commit(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let tx = tx
            .into_any()
            .downcast::<MemoryRestrictionTx>()
            .ok()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))?;
        let mut state = self.lock()?;
        let conflict =
            || StoreError::Backend("a concurrent transaction changed the same restriction".into());
        for (id, staged) in &tx.staged {
            if state.restrictions.get(id) != staged.base.as_ref() {
                return Err(conflict());
            }
        }
        // Checked against the state the commit leaves: committed rows with this transaction's
        // writes in place, so a lift and a fresh restriction of the same purpose commit together.
        let after = |id: &RestrictionId| tx.staged.get(id).map(|s| &s.row);
        for staged in tx.staged.values() {
            let row = &staged.row;
            let taken = row.is_active()
                && state
                    .restrictions
                    .values()
                    .map(|r| after(&r.id).unwrap_or(r))
                    .chain(tx.staged.values().map(|s| &s.row))
                    .any(|r| r.id != row.id && same_slot(r, &row.subject, &row.purpose));
            if taken {
                return Err(conflict());
            }
        }
        for (id, staged) in tx.staged {
            state.restrictions.insert(id, staged.row);
        }
        Ok(())
    }

    async fn restrict(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewRestriction,
        at: OffsetDateTime,
    ) -> Result<RestrictionId, StoreError> {
        let tx = self.own_restriction_tx(tx)?;
        let staged = tx
            .staged
            .values()
            .find(|s| same_slot(&s.row, &new.subject, &new.purpose))
            .map(|s| (s.base.clone(), s.row.clone()));
        let existing = match staged {
            Some(pair) => Some(pair),
            None => self
                .lock()?
                .restrictions
                .values()
                .find(|r| {
                    same_slot(r, &new.subject, &new.purpose) && !tx.staged.contains_key(&r.id)
                })
                .map(|r| (Some(r.clone()), r.clone())),
        };
        let (base, row) = match existing {
            Some((base, mut row)) => {
                // An objection asks for more than a restriction and withdraws a scheduled lift,
                // which answered the restriction only.
                if new.basis == RestrictionBasis::Objection
                    && row.basis != RestrictionBasis::Objection
                {
                    row.basis = RestrictionBasis::Objection;
                    row.lift_due_at = None;
                    row.lift_note = None;
                }
                (base, row)
            }
            None => (
                None,
                Restriction {
                    id: RestrictionId::new(),
                    subject: new.subject.clone(),
                    purpose: new.purpose.clone(),
                    basis: new.basis,
                    since: at,
                    lifted_at: None,
                    lift_due_at: None,
                    lift_note: None,
                    external_ref: new.external_ref.clone(),
                },
            ),
        };
        let id = row.id;
        tx.stage(base, row);
        Ok(id)
    }

    async fn schedule_lift(
        &self,
        tx: &mut dyn StoreTx,
        id: RestrictionId,
        note: &str,
        due: OffsetDateTime,
    ) -> Result<Option<Restriction>, StoreError> {
        let note = checked_note(note)?;
        let tx = self.own_restriction_tx(tx)?;
        let Some((base, mut row)) = self.staged_or_stored(tx, id)? else {
            return Ok(None);
        };
        if !row.is_active() || row.lift_due_at.is_some() {
            return Ok(None);
        }
        row.lift_due_at = Some(due.max(row.since));
        row.lift_note = Some(note.to_owned());
        tx.stage(base, row.clone());
        Ok(Some(row))
    }

    async fn lift_due(&self, now: OffsetDateTime) -> Result<Vec<Restriction>, StoreError> {
        let mut state = self.lock()?;
        let mut lifted = Vec::new();
        for row in state.restrictions.values_mut() {
            if let (None, Some(due)) = (row.lifted_at, row.lift_due_at)
                && due <= now
            {
                // Takes effect at the time announced, not at the time this pass ran.
                row.lifted_at = Some(due);
                lifted.push(row.clone());
            }
        }
        Ok(lifted)
    }

    async fn lift(
        &self,
        tx: &mut dyn StoreTx,
        id: RestrictionId,
        note: &str,
        at: OffsetDateTime,
    ) -> Result<Option<Restriction>, StoreError> {
        let note = checked_note(note)?;
        let tx = self.own_restriction_tx(tx)?;
        let Some((base, mut row)) = self.staged_or_stored(tx, id)? else {
            return Ok(None);
        };
        if !row.is_active() {
            return Ok(None);
        }
        row.lifted_at = Some(at.max(row.since));
        row.lift_note = Some(note.to_owned());
        tx.stage(base, row.clone());
        Ok(Some(row))
    }

    async fn get(&self, id: RestrictionId) -> Result<Option<Restriction>, StoreError> {
        Ok(self.lock()?.restrictions.get(&id).cloned())
    }

    async fn active_for(&self, subject: &SubjectRef) -> Result<Vec<Restriction>, StoreError> {
        let mut rows: Vec<_> = self
            .lock()?
            .restrictions
            .values()
            .filter(|r| r.is_active() && r.subject == *subject)
            .cloned()
            .collect();
        rows.sort_by(|a, b| a.purpose.cmp(&b.purpose));
        Ok(rows)
    }

    async fn history_for(&self, subject: &SubjectRef) -> Result<Vec<Restriction>, StoreError> {
        let mut rows: Vec<_> = self
            .lock()?
            .restrictions
            .values()
            .filter(|r| r.subject == *subject)
            .cloned()
            .collect();
        rows.sort_by(|a, b| b.since.cmp(&a.since).then(b.id.cmp(&a.id)));
        Ok(rows)
    }

    async fn restricted_subjects(
        &self,
        tenant: &TenantId,
        purpose: &Purpose,
    ) -> Result<Vec<SubjectRef>, StoreError> {
        let mut subjects: Vec<_> = self
            .lock()?
            .restrictions
            .values()
            .filter(|r| r.is_active() && r.subject.tenant() == tenant && r.purpose == *purpose)
            .map(|r| r.subject.clone())
            .collect();
        subjects.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(subjects)
    }
}
