//! Rectifications and recipient notices: the Postgres [`RectificationStore`].

use async_trait::async_trait;
use tabula_core::{
    NewRectification, Notice, NoticeCause, NoticeId, NoticeOutcome, RecipientId, Rectification,
    RectificationId, RectificationStore, StoreError, StoreTx, SubjectRef, TenantId,
    check_notice_page, checked_settle_note,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{PgJobStore, TxRole, backend, corrupt};

struct RectificationRow {
    id: Uuid,
    tenant_id: String,
    subject_ref: String,
    sections: Vec<String>,
    note: String,
    external_ref: Option<String>,
    recorded_at: OffsetDateTime,
}

impl TryFrom<RectificationRow> for Rectification {
    type Error = StoreError;

    fn try_from(row: RectificationRow) -> Result<Self, StoreError> {
        Ok(Self {
            id: RectificationId::from_uuid(row.id),
            subject: SubjectRef::in_tenant(
                TenantId::new(row.tenant_id).map_err(corrupt)?,
                row.subject_ref,
            )
            .map_err(corrupt)?,
            sections: row.sections.into_iter().collect(),
            note: row.note,
            external_ref: row.external_ref,
            recorded_at: row.recorded_at,
        })
    }
}

struct NoticeRow {
    id: Uuid,
    tenant_id: String,
    recipient: String,
    cause_kind: String,
    cause_id: Uuid,
    required_at: OffsetDateTime,
    settled_at: Option<OffsetDateTime>,
    outcome: Option<String>,
    settle_note: Option<String>,
}

impl TryFrom<NoticeRow> for Notice {
    type Error = StoreError;

    fn try_from(row: NoticeRow) -> Result<Self, StoreError> {
        let settled = match (row.settled_at, row.outcome) {
            (None, None) => None,
            (Some(at), Some(outcome)) => Some((
                at,
                NoticeOutcome::parse(&outcome)
                    .ok_or_else(|| corrupt(format!("notice outcome {outcome:?}")))?,
            )),
            _ => return Err(corrupt("a notice settled without an outcome")),
        };
        Ok(Self {
            id: NoticeId::from_uuid(row.id),
            tenant: TenantId::new(row.tenant_id).map_err(corrupt)?,
            recipient: RecipientId::new(row.recipient).map_err(corrupt)?,
            cause: NoticeCause::parse(&row.cause_kind, row.cause_id)
                .ok_or_else(|| corrupt(format!("notice cause {:?}", row.cause_kind)))?,
            required_at: row.required_at,
            settled,
            settle_note: row.settle_note,
        })
    }
}

#[async_trait]
impl RectificationStore for PgJobStore {
    async fn begin_notices(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        let tx = self.pool.begin().await.map_err(backend)?;
        Ok(Box::new(self.begin_tx(tx, TxRole::Notice)))
    }

    async fn commit_notices(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let store_tx = self.own_boxed_tx(tx, TxRole::Notice)?;
        store_tx.tx.commit().await.map_err(backend)
    }

    async fn record_rectification(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewRectification,
        at: OffsetDateTime,
    ) -> Result<RectificationId, StoreError> {
        new.check()?;
        let tx = self.own_tx(tx)?;
        let id = RectificationId::new();
        let sections: Vec<String> = new.sections.iter().cloned().collect();
        sqlx::query!(
            "INSERT INTO tabula.rectifications \
                 (id, tenant_id, subject_ref, sections, note, external_ref, recorded_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7)",
            id.as_uuid(),
            new.subject.tenant().as_str(),
            new.subject.id(),
            &sections,
            new.note.trim(),
            new.external_ref.as_deref(),
            at,
        )
        .execute(&mut *tx.tx)
        .await
        .map_err(backend)?;
        Ok(id)
    }

    async fn rectification(
        &self,
        id: RectificationId,
    ) -> Result<Option<Rectification>, StoreError> {
        let row = sqlx::query_as!(
            RectificationRow,
            "SELECT id, tenant_id, subject_ref, sections, note, external_ref, recorded_at \
             FROM tabula.rectifications WHERE id = $1",
            id.as_uuid(),
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(Rectification::try_from).transpose()
    }

    async fn rectifications_for(
        &self,
        subject: &SubjectRef,
    ) -> Result<Vec<Rectification>, StoreError> {
        let rows = sqlx::query_as!(
            RectificationRow,
            "SELECT id, tenant_id, subject_ref, sections, note, external_ref, recorded_at \
             FROM tabula.rectifications WHERE tenant_id = $1 AND subject_ref = $2 \
             ORDER BY recorded_at, id",
            subject.tenant().as_str(),
            subject.id(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter().map(Rectification::try_from).collect()
    }

    async fn require_notices(
        &self,
        tx: &mut dyn StoreTx,
        cause: NoticeCause,
        recipients: &[RecipientId],
        at: OffsetDateTime,
    ) -> Result<Vec<NoticeId>, StoreError> {
        let mut names: Vec<String> = recipients.iter().map(|r| r.as_str().to_owned()).collect();
        names.sort_unstable();
        if names.windows(2).any(|w| w[0] == w[1]) {
            return Err(corrupt("a recipient is named twice"));
        }
        let tx = self.own_tx(tx)?;
        let id = cause.id();
        let tenant = match cause {
            NoticeCause::Rectification(_) => {
                sqlx::query_scalar!(
                    "SELECT tenant_id FROM tabula.rectifications WHERE id = $1",
                    id
                )
                .fetch_optional(&mut *tx.tx)
                .await
            }
            NoticeCause::Erasure(_) => {
                sqlx::query_scalar!(
                    "SELECT tenant_id FROM tabula.jobs WHERE id = $1 AND kind = 'erase'",
                    id
                )
                .fetch_optional(&mut *tx.tx)
                .await
            }
            NoticeCause::Restriction(_) => {
                sqlx::query_scalar!(
                    "SELECT tenant_id FROM tabula.processing_restrictions WHERE id = $1",
                    id
                )
                .fetch_optional(&mut *tx.tx)
                .await
            }
        }
        .map_err(backend)?
        .ok_or_else(|| corrupt(format!("no {} {id} to notify of", cause.kind())))?;
        let mut ids = Vec::with_capacity(recipients.len());
        for recipient in recipients {
            // The no-op update makes RETURNING hand back a notice already owed.
            let notice = sqlx::query_scalar!(
                "INSERT INTO tabula.recipient_notices \
                     (id, tenant_id, recipient, cause_kind, cause_id, required_at) \
                 VALUES ($1, $2, $3, $4, $5, $6) \
                 ON CONFLICT (cause_kind, cause_id, recipient) \
                 DO UPDATE SET recipient = EXCLUDED.recipient \
                 RETURNING id",
                NoticeId::new().as_uuid(),
                tenant,
                recipient.as_str(),
                cause.kind(),
                id,
                at,
            )
            .fetch_one(&mut *tx.tx)
            .await
            .map_err(backend)?;
            ids.push(NoticeId::from_uuid(notice));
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
        let tx = self.own_tx(tx)?;
        let row = sqlx::query_as!(
            NoticeRow,
            "UPDATE tabula.recipient_notices \
             SET settled_at = GREATEST($2, required_at), outcome = $3, settle_note = $4 \
             WHERE id = $1 AND settled_at IS NULL \
             RETURNING id, tenant_id, recipient, cause_kind, cause_id, required_at, settled_at, \
                       outcome, settle_note",
            id.as_uuid(),
            at,
            outcome.as_str(),
            note,
        )
        .fetch_optional(&mut *tx.tx)
        .await
        .map_err(backend)?;
        row.map(Notice::try_from).transpose()
    }

    async fn notices_for(&self, cause: NoticeCause) -> Result<Vec<Notice>, StoreError> {
        let rows = sqlx::query_as!(
            NoticeRow,
            "SELECT id, tenant_id, recipient, cause_kind, cause_id, required_at, settled_at, \
                    outcome, settle_note \
             FROM tabula.recipient_notices WHERE cause_kind = $1 AND cause_id = $2 \
             ORDER BY required_at, id",
            cause.kind(),
            cause.id(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter().map(Notice::try_from).collect()
    }

    async fn pending_notices(
        &self,
        tenant: &TenantId,
        after: Option<NoticeId>,
        limit: u32,
    ) -> Result<Vec<Notice>, StoreError> {
        let limit = check_notice_page(limit)?;
        let rows = sqlx::query_as!(
            NoticeRow,
            "SELECT id, tenant_id, recipient, cause_kind, cause_id, required_at, settled_at, \
                    outcome, settle_note \
             FROM tabula.recipient_notices \
             WHERE tenant_id = $1 AND settled_at IS NULL AND ($2::uuid IS NULL OR id > $2) \
             ORDER BY id LIMIT $3",
            tenant.as_str(),
            after.map(NoticeId::as_uuid),
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter().map(Notice::try_from).collect()
    }
}
