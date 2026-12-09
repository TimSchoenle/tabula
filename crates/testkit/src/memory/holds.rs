//! Legal holds for [`MemoryStore`]: the in-memory [`LegalHoldStore`].

use std::any::Any;
use std::collections::BTreeMap;

use async_trait::async_trait;
use tabula_core::{
    AuditAction, Exemption, HoldId, JobId, LeaseId, LegalHold, LegalHoldStore, NewHold, StoreError,
    StoreTx, SubjectRef, TaskId, checked_hold_text,
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{MemoryStore, State, corrupt};

/// A transaction from [`MemoryStore`]'s [`LegalHoldStore::begin_holds`]. Its writes are staged
/// and apply together when it commits, and not at all when it is dropped. Reads inside it see
/// its own writes.
///
/// A release staged here is refused at commit when another transaction released the same hold
/// first, where Postgres would make this one wait and then find nothing to release.
pub struct MemoryHoldTx {
    store: Uuid,
    /// Each hold written, with the committed row it was based on (`None` for a new one).
    staged: BTreeMap<HoldId, (Option<LegalHold>, LegalHold)>,
}

impl std::fmt::Debug for MemoryHoldTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // The rows name subjects and carry reasons: only their number is shown.
        f.debug_struct("MemoryHoldTx")
            .field("staged", &self.staged.len())
            .finish_non_exhaustive()
    }
}

impl StoreTx for MemoryHoldTx {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl MemoryStore {
    fn own_hold_tx<'a>(&self, tx: &'a mut dyn StoreTx) -> Result<&'a mut MemoryHoldTx, StoreError> {
        tx.as_any()
            .downcast_mut::<MemoryHoldTx>()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))
    }
}

impl State {
    /// Appends the audit events of a hold going from `base` to `row`, as `tabula-store-pg`'s
    /// trigger does.
    fn audit_hold(&mut self, base: Option<&LegalHold>, row: &LegalHold) {
        let tenant = row.subject.tenant().clone();
        if base.is_none() {
            self.append_event(
                tenant.clone(),
                None,
                row.placed_at,
                AuditAction::HoldPlaced {
                    hold: row.id,
                    basis: row.basis,
                    sections: row.sections.as_ref().map(|s| s.iter().cloned().collect()),
                    until: row.until,
                },
            );
        }
        if let Some(released) = row.released_at
            && base.is_none_or(|base| base.released_at.is_none())
        {
            self.append_event(
                tenant,
                None,
                released,
                AuditAction::HoldReleased { hold: row.id },
            );
        }
    }
}

#[async_trait]
impl LegalHoldStore for MemoryStore {
    async fn begin_holds(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        Ok(Box::new(MemoryHoldTx {
            store: self.id,
            staged: BTreeMap::new(),
        }))
    }

    async fn commit_holds(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let tx = tx
            .into_any()
            .downcast::<MemoryHoldTx>()
            .ok()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))?;
        let mut state = self.lock()?;
        for (id, (base, _)) in &tx.staged {
            if state.holds.get(id) != base.as_ref() {
                return Err(StoreError::Backend(
                    "a concurrent transaction changed the same hold".into(),
                ));
            }
        }
        let changed = !tx.staged.is_empty();
        for (id, (base, row)) in tx.staged {
            state.audit_hold(base.as_ref(), &row);
            state.holds.insert(id, row);
        }
        drop(state);
        if changed {
            self.events.notify_waiters();
        }
        Ok(())
    }

    async fn place_hold(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewHold,
        at: OffsetDateTime,
    ) -> Result<HoldId, StoreError> {
        new.check(at)?;
        let tx = self.own_hold_tx(tx)?;
        let row = LegalHold {
            id: HoldId::new(),
            subject: new.subject.clone(),
            sections: new.sections.clone(),
            basis: new.basis,
            reason: new.reason.trim().to_owned(),
            until: new.until,
            external_ref: new.external_ref.clone(),
            placed_at: at,
            released_at: None,
            release_note: None,
        };
        let id = row.id;
        tx.staged.insert(id, (None, row));
        Ok(id)
    }

    async fn release_hold(
        &self,
        tx: &mut dyn StoreTx,
        id: HoldId,
        note: &str,
        at: OffsetDateTime,
    ) -> Result<Option<LegalHold>, StoreError> {
        let note = checked_hold_text(note, "a release note")?;
        let committed = self.lock()?.holds.get(&id).cloned();
        let tx = self.own_hold_tx(tx)?;
        let (base, mut row) = match tx.staged.remove(&id) {
            Some(staged) => staged,
            None => match committed {
                Some(row) => (Some(row.clone()), row),
                None => return Ok(None),
            },
        };
        if row.released_at.is_some() {
            tx.staged.insert(id, (base, row));
            return Ok(None);
        }
        row.released_at = Some(at.max(row.placed_at));
        row.release_note = Some(note.to_owned());
        tx.staged.insert(id, (base, row.clone()));
        Ok(Some(row))
    }

    async fn hold(&self, id: HoldId) -> Result<Option<LegalHold>, StoreError> {
        Ok(self.lock()?.holds.get(&id).cloned())
    }

    async fn active_holds(
        &self,
        subject: &SubjectRef,
        at: OffsetDateTime,
    ) -> Result<Vec<LegalHold>, StoreError> {
        let state = self.lock()?;
        let mut holds: Vec<LegalHold> = state
            .holds
            .values()
            .filter(|hold| hold.subject == *subject && hold.is_active(at))
            .cloned()
            .collect();
        holds.sort_by_key(|hold| (hold.placed_at, hold.id));
        Ok(holds)
    }

    async fn record_exemptions(
        &self,
        task: TaskId,
        lease: LeaseId,
        exemptions: &[Exemption],
        at: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        let mut state = self.lock()?;
        let Some((job, _, _)) = state.owned(task, lease) else {
            return Ok(false);
        };
        let tenant = state
            .jobs
            .get(&job)
            .map(|row| row.tenant.clone())
            .ok_or_else(|| corrupt(format!("no job {job} to record exemptions for")))?;
        let mut rows = BTreeMap::new();
        for exemption in exemptions {
            if exemption.section.is_empty() || !state.holds.contains_key(&exemption.hold) {
                return Err(corrupt("an exemption names a section and a recorded hold"));
            }
            if rows
                .insert(exemption.section.clone(), exemption.clone())
                .is_some()
            {
                return Err(corrupt(format!(
                    "section {} is exempted twice",
                    exemption.section
                )));
            }
        }
        for exemption in rows.values() {
            state.append_event(
                tenant.clone(),
                Some(job),
                at,
                AuditAction::SectionExempted {
                    section: exemption.section.clone(),
                    hold: exemption.hold,
                    basis: exemption.basis,
                },
            );
        }
        state.exemptions.insert(job, rows.into_values().collect());
        drop(state);
        if !exemptions.is_empty() {
            self.events.notify_waiters();
        }
        Ok(true)
    }

    async fn exemptions(&self, job: JobId) -> Result<Vec<Exemption>, StoreError> {
        Ok(self
            .lock()?
            .exemptions
            .get(&job)
            .cloned()
            .unwrap_or_default())
    }
}
