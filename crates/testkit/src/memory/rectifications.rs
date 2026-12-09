//! Rectifications and recipient notices for [`MemoryStore`]: the in-memory
//! [`RectificationStore`].

use std::any::Any;
use std::collections::BTreeMap;

use async_trait::async_trait;
use tabula_core::{
    AuditAction, JobId, JobKind, NewRectification, Notice, NoticeCause, NoticeId, NoticeOutcome,
    RecipientId, Rectification, RectificationId, RectificationStore, StoreError, StoreTx,
    SubjectRef, TenantId, check_notice_page, checked_settle_note,
};
use time::OffsetDateTime;
use uuid::Uuid;

use super::{MemoryStore, State, corrupt};

/// A transaction from [`MemoryStore`]'s [`RectificationStore::begin_notices`]. Its writes are
/// staged and apply together when it commits, and not at all when it is dropped. Reads inside
/// it see its own writes.
///
/// Where Postgres would make a second transaction wait for the first, this store refuses the
/// second's commit: when a notice it settles was settled since it read it, or when a notice it
/// adds was added for the same cause and recipient since. The caller retries.
pub struct MemoryNoticeTx {
    store: Uuid,
    rectifications: Vec<Rectification>,
    /// Each notice written, with the committed row it was based on (`None` for a new one).
    notices: BTreeMap<NoticeId, (Option<Notice>, Notice)>,
}

impl std::fmt::Debug for MemoryNoticeTx {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryNoticeTx")
            .field("rectifications", &self.rectifications.len())
            .field("notices", &self.notices.len())
            .finish_non_exhaustive()
    }
}

impl StoreTx for MemoryNoticeTx {
    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn into_any(self: Box<Self>) -> Box<dyn Any> {
        self
    }
}

impl MemoryStore {
    fn own_notice_tx<'a>(
        &self,
        tx: &'a mut dyn StoreTx,
    ) -> Result<&'a mut MemoryNoticeTx, StoreError> {
        tx.as_any()
            .downcast_mut::<MemoryNoticeTx>()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))
    }
}

/// The job an erasure notice is about, which its events also belong to.
const fn job_of(cause: NoticeCause) -> Option<JobId> {
    match cause {
        NoticeCause::Erasure(job) => Some(job),
        _ => None,
    }
}

impl State {
    /// Appends the audit events of a notice going from `base` to `row`, as `tabula-store-pg`'s
    /// trigger does.
    fn audit_notice(&mut self, base: Option<&Notice>, row: &Notice) {
        let job = job_of(row.cause);
        if base.is_none() {
            self.append_event(
                row.tenant.clone(),
                job,
                row.required_at,
                AuditAction::NoticeRequired {
                    notice: row.id,
                    recipient: row.recipient.clone(),
                    cause: row.cause,
                },
            );
        }
        if let Some((at, outcome)) = row.settled
            && base.is_none_or(|base| base.settled.is_none())
        {
            self.append_event(
                row.tenant.clone(),
                job,
                at,
                AuditAction::NoticeSettled {
                    notice: row.id,
                    recipient: row.recipient.clone(),
                    outcome,
                },
            );
        }
    }

    /// The tenant of `cause`, if the store holds it.
    fn tenant_of(&self, cause: NoticeCause) -> Option<TenantId> {
        match cause {
            NoticeCause::Rectification(id) => self
                .rectifications
                .get(&id)
                .map(|r| r.subject.tenant().clone()),
            NoticeCause::Erasure(job) => self
                .jobs
                .get(&job)
                .filter(|j| j.kind == JobKind::Erase)
                .map(|j| j.tenant.clone()),
            NoticeCause::Restriction(id) => self
                .restrictions
                .get(&id)
                .map(|r| r.subject.tenant().clone()),
        }
    }

    /// Deletes the rectifications of `subject`, as `forget_subject` does.
    pub(super) fn forget_rectifications(&mut self, subject: &SubjectRef) {
        self.rectifications.retain(|_, r| r.subject != *subject);
    }
}

#[async_trait]
impl RectificationStore for MemoryStore {
    async fn begin_notices(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        Ok(Box::new(MemoryNoticeTx {
            store: self.id,
            rectifications: Vec::new(),
            notices: BTreeMap::new(),
        }))
    }

    async fn commit_notices(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let tx = tx
            .into_any()
            .downcast::<MemoryNoticeTx>()
            .ok()
            .filter(|tx| tx.store == self.id)
            .ok_or_else(|| corrupt("the transaction is not this store's"))?;
        let mut state = self.lock()?;
        let conflict =
            || StoreError::Backend("a concurrent transaction changed the same notice".into());
        for (id, (base, row)) in &tx.notices {
            match base {
                Some(base) if state.notices.get(id) != Some(base) => return Err(conflict()),
                None if state
                    .notices
                    .values()
                    .any(|n| n.cause == row.cause && n.recipient == row.recipient) =>
                {
                    return Err(conflict());
                }
                _ => {}
            }
        }
        let changed = !tx.rectifications.is_empty() || !tx.notices.is_empty();
        for row in tx.rectifications {
            state.append_event(
                row.subject.tenant().clone(),
                None,
                row.recorded_at,
                AuditAction::RectificationRecorded {
                    rectification: row.id,
                    sections: row.sections.iter().cloned().collect(),
                },
            );
            state.rectifications.insert(row.id, row);
        }
        // In the order they were asked for, as the Postgres statements run.
        let mut notices: Vec<(Option<Notice>, Notice)> = tx.notices.into_values().collect();
        notices.sort_by_key(|(_, row)| (row.required_at, row.id));
        for (base, row) in notices {
            state.audit_notice(base.as_ref(), &row);
            state.notices.insert(row.id, row);
        }
        drop(state);
        if changed {
            self.events.notify_waiters();
        }
        Ok(())
    }

    async fn record_rectification(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewRectification,
        at: OffsetDateTime,
    ) -> Result<RectificationId, StoreError> {
        new.check()?;
        let tx = self.own_notice_tx(tx)?;
        let row = Rectification {
            id: RectificationId::new(),
            subject: new.subject.clone(),
            sections: new.sections.clone(),
            note: new.note.trim().to_owned(),
            external_ref: new.external_ref.clone(),
            recorded_at: at,
        };
        let id = row.id;
        tx.rectifications.push(row);
        Ok(id)
    }

    async fn rectification(
        &self,
        id: RectificationId,
    ) -> Result<Option<Rectification>, StoreError> {
        Ok(self.lock()?.rectifications.get(&id).cloned())
    }

    async fn rectifications_for(
        &self,
        subject: &SubjectRef,
    ) -> Result<Vec<Rectification>, StoreError> {
        let mut rows: Vec<Rectification> = self
            .lock()?
            .rectifications
            .values()
            .filter(|r| r.subject == *subject)
            .cloned()
            .collect();
        rows.sort_by_key(|r| (r.recorded_at, r.id));
        Ok(rows)
    }

    async fn require_notices(
        &self,
        tx: &mut dyn StoreTx,
        cause: NoticeCause,
        recipients: &[RecipientId],
        at: OffsetDateTime,
    ) -> Result<Vec<NoticeId>, StoreError> {
        let mut names: Vec<&RecipientId> = recipients.iter().collect();
        names.sort_unstable();
        if names.windows(2).any(|w| w[0] == w[1]) {
            return Err(corrupt("a recipient is named twice"));
        }
        // Only the ids of the notices this cause already owes, by recipient.
        let (tenant, committed) = {
            let state = self.lock()?;
            let owed: BTreeMap<RecipientId, NoticeId> = state
                .notices
                .values()
                .filter(|n| n.cause == cause)
                .map(|n| (n.recipient.clone(), n.id))
                .collect();
            (state.tenant_of(cause), owed)
        };
        let tx = self.own_notice_tx(tx)?;
        let tenant = match tenant {
            Some(tenant) => tenant,
            None => match cause {
                NoticeCause::Rectification(id) => tx
                    .rectifications
                    .iter()
                    .find(|r| r.id == id)
                    .map(|r| r.subject.tenant().clone())
                    .ok_or_else(|| corrupt(format!("no rectification {id} to notify of")))?,
                other => {
                    return Err(corrupt(format!(
                        "no {} {} to notify of",
                        other.kind(),
                        other.id()
                    )));
                }
            },
        };
        let mut ids = Vec::with_capacity(recipients.len());
        for recipient in recipients {
            let owed = |n: &Notice| n.cause == cause && n.recipient == *recipient;
            let existing = tx
                .notices
                .values()
                .map(|(_, row)| row)
                .find(|n| owed(n))
                .map(|n| n.id)
                .or_else(|| committed.get(recipient).copied());
            let id = if let Some(id) = existing {
                id
            } else {
                let row = Notice {
                    id: NoticeId::new(),
                    tenant: tenant.clone(),
                    recipient: recipient.clone(),
                    cause,
                    required_at: at,
                    settled: None,
                    settle_note: None,
                };
                let id = row.id;
                tx.notices.insert(id, (None, row));
                id
            };
            ids.push(id);
        }
        Ok(ids)
    }

    async fn settle_notice(
        &self,
        tx: &mut dyn StoreTx,
        id: NoticeId,
        outcome: NoticeOutcome,
        note: Option<&str>,
        at: OffsetDateTime,
    ) -> Result<Option<Notice>, StoreError> {
        let note = checked_settle_note(outcome, note)?;
        let committed = self.lock()?.notices.get(&id).cloned();
        let tx = self.own_notice_tx(tx)?;
        let (base, mut row) = match tx.notices.remove(&id) {
            Some(staged) => staged,
            None => match committed {
                Some(row) => (Some(row.clone()), row),
                None => return Ok(None),
            },
        };
        if row.settled.is_some() {
            tx.notices.insert(id, (base, row));
            return Ok(None);
        }
        row.settled = Some((at.max(row.required_at), outcome));
        row.settle_note = note.map(str::to_owned);
        tx.notices.insert(id, (base, row.clone()));
        Ok(Some(row))
    }

    async fn notices_for(&self, cause: NoticeCause) -> Result<Vec<Notice>, StoreError> {
        let mut rows: Vec<Notice> = self
            .lock()?
            .notices
            .values()
            .filter(|n| n.cause == cause)
            .cloned()
            .collect();
        rows.sort_by_key(|n| (n.required_at, n.id));
        Ok(rows)
    }

    async fn pending_notices(
        &self,
        tenant: &TenantId,
        after: Option<NoticeId>,
        limit: u32,
    ) -> Result<Vec<Notice>, StoreError> {
        let limit = usize::try_from(check_notice_page(limit)?).unwrap_or(usize::MAX);
        Ok(self
            .lock()?
            .notices
            .values()
            .filter(|n| n.tenant == *tenant && n.settled.is_none())
            .filter(|n| after.is_none_or(|after| n.id > after))
            .take(limit)
            .cloned()
            .collect())
    }
}
