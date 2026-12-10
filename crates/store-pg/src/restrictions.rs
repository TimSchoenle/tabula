//! Processing restrictions: the Postgres [`RestrictionStore`] and [`RestrictionFeed`].

use async_trait::async_trait;
use tabula_core::{
    NewRestriction, Purpose, Restriction, RestrictionBasis, RestrictionChange, RestrictionCursor,
    RestrictionFeed, RestrictionId, RestrictionPage, RestrictionStore, StoreError, StoreTx,
    SubjectRef, TenantId, check_restriction_page,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{PgJobStore, TxRole, backend, corrupt};

/// Longest lift note stored, matching the column's check.
const MAX_NOTE: usize = 2000;

/// The trimmed note, or an error for one the column would refuse.
fn checked_note(note: &str) -> Result<&str, StoreError> {
    let note = note.trim();
    if note.is_empty() || note.len() > MAX_NOTE {
        return Err(corrupt("a lift note is 1 to 2000 bytes"));
    }
    Ok(note)
}

struct Row {
    id: Uuid,
    tenant_id: String,
    subject_ref: String,
    purpose: String,
    basis: String,
    since: OffsetDateTime,
    lifted_at: Option<OffsetDateTime>,
    lift_due_at: Option<OffsetDateTime>,
    lift_note: Option<String>,
    external_ref: Option<String>,
}

impl TryFrom<Row> for Restriction {
    type Error = StoreError;

    fn try_from(row: Row) -> Result<Self, StoreError> {
        Ok(Self {
            id: RestrictionId::from_uuid(row.id),
            subject: SubjectRef::in_tenant(
                TenantId::new(row.tenant_id).map_err(corrupt)?,
                row.subject_ref,
            )
            .map_err(corrupt)?,
            purpose: Purpose::new(row.purpose).map_err(corrupt)?,
            basis: RestrictionBasis::parse(&row.basis)
                .ok_or_else(|| corrupt(format!("restriction basis {:?}", row.basis)))?,
            since: row.since,
            lifted_at: row.lifted_at,
            lift_due_at: row.lift_due_at,
            lift_note: row.lift_note,
            external_ref: row.external_ref,
        })
    }
}

#[async_trait]
impl RestrictionStore for PgJobStore {
    async fn begin(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        let tx = self.pool.begin().await.map_err(backend)?;
        Ok(Box::new(self.begin_tx(tx, TxRole::Restriction)))
    }

    async fn commit(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let store_tx = self.own_boxed_tx(tx, TxRole::Restriction)?;
        store_tx.tx.commit().await.map_err(backend)
    }

    async fn restrict(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewRestriction,
        at: OffsetDateTime,
    ) -> Result<RestrictionId, StoreError> {
        let tx = self.own_tx(tx)?;
        // The upsert's target is the partial unique index, so a second request for a purpose
        // already restricted returns the restriction in force instead of failing. An objection
        // that upgrades the basis withdraws a scheduled lift: that lift answered the
        // restriction, and the objection needs a decision of its own.
        let id = sqlx::query_scalar!(
            "INSERT INTO tabula.processing_restrictions \
                 (id, subject_ref, purpose, basis, since, external_ref, tenant_id, changed_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $5) \
             ON CONFLICT (tenant_id, purpose, subject_ref) WHERE lifted_at IS NULL \
             DO UPDATE SET basis = CASE WHEN EXCLUDED.basis = 'objection' \
                                        THEN 'objection' \
                                        ELSE tabula.processing_restrictions.basis END, \
                 lift_due_at = CASE WHEN EXCLUDED.basis = 'objection' \
                                         AND tabula.processing_restrictions.basis <> 'objection' \
                                    THEN NULL \
                                    ELSE tabula.processing_restrictions.lift_due_at END, \
                 lift_note = CASE WHEN EXCLUDED.basis = 'objection' \
                                       AND tabula.processing_restrictions.basis <> 'objection' \
                                  THEN NULL \
                                  ELSE tabula.processing_restrictions.lift_note END, \
                 changed_at = GREATEST(EXCLUDED.since, tabula.processing_restrictions.since) \
             RETURNING id",
            RestrictionId::new().as_uuid(),
            new.subject.id(),
            new.purpose.as_str(),
            new.basis.as_str(),
            at,
            new.external_ref.as_deref(),
            new.subject.tenant().as_str(),
        )
        .fetch_one(&mut *tx.tx)
        .await
        .map_err(backend)?;
        Ok(RestrictionId::from_uuid(id))
    }

    async fn schedule_lift(
        &self,
        tx: &mut dyn StoreTx,
        id: RestrictionId,
        note: &str,
        due: OffsetDateTime,
        at: OffsetDateTime,
    ) -> Result<Option<Restriction>, StoreError> {
        let note = checked_note(note)?;
        let tx = self.own_tx(tx)?;
        let row = sqlx::query_as!(
            Row,
            "UPDATE tabula.processing_restrictions \
             SET lift_due_at = GREATEST($2, since), lift_note = $3, changed_at = GREATEST($4, since) \
             WHERE id = $1 AND lifted_at IS NULL AND lift_due_at IS NULL \
             RETURNING id, tenant_id, subject_ref, purpose, basis, since, lifted_at, lift_due_at, lift_note, \
                       external_ref",
            id.as_uuid(),
            due,
            note,
            at,
        )
        .fetch_optional(&mut *tx.tx)
        .await
        .map_err(backend)?;
        row.map(Restriction::try_from).transpose()
    }

    async fn lift_due(
        &self,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<Restriction>, StoreError> {
        let limit = check_restriction_page(limit)?;
        // Takes effect at the time announced, not at the time this pass happened to run.
        let rows = sqlx::query_as!(
            Row,
            r#"WITH lifted AS (
                 UPDATE tabula.processing_restrictions
                 SET lifted_at = lift_due_at, changed_at = lift_due_at
                 WHERE id IN (
                     SELECT id FROM tabula.processing_restrictions
                     WHERE lifted_at IS NULL AND lift_due_at IS NOT NULL AND lift_due_at <= $1
                     ORDER BY lift_due_at, id
                     LIMIT $2
                     FOR UPDATE SKIP LOCKED
                 )
                 RETURNING id, tenant_id, subject_ref, purpose, basis, since, lifted_at,
                           lift_due_at, lift_note, external_ref
             )
             SELECT id AS "id!", tenant_id AS "tenant_id!", subject_ref AS "subject_ref!",
                    purpose AS "purpose!", basis AS "basis!", since AS "since!", lifted_at,
                    lift_due_at, lift_note, external_ref
             FROM lifted ORDER BY lift_due_at, id"#,
            now,
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter().map(Restriction::try_from).collect()
    }

    async fn lift(
        &self,
        tx: &mut dyn StoreTx,
        id: RestrictionId,
        note: &str,
        at: OffsetDateTime,
    ) -> Result<Option<Restriction>, StoreError> {
        let note = checked_note(note)?;
        let tx = self.own_tx(tx)?;
        let row = sqlx::query_as!(
            Row,
            "UPDATE tabula.processing_restrictions \
             SET lifted_at = GREATEST($2, since), lift_note = $3, changed_at = GREATEST($2, since) \
             WHERE id = $1 AND lifted_at IS NULL \
             RETURNING id, tenant_id, subject_ref, purpose, basis, since, lifted_at, lift_due_at, lift_note, external_ref",
            id.as_uuid(),
            at,
            note,
        )
        .fetch_optional(&mut *tx.tx)
        .await
        .map_err(backend)?;
        row.map(Restriction::try_from).transpose()
    }

    async fn get(&self, id: RestrictionId) -> Result<Option<Restriction>, StoreError> {
        let row = sqlx::query_as!(
            Row,
            "SELECT id, tenant_id, subject_ref, purpose, basis, since, lifted_at, lift_due_at, lift_note, external_ref \
             FROM tabula.processing_restrictions WHERE id = $1",
            id.as_uuid(),
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(Restriction::try_from).transpose()
    }

    async fn active_for(&self, subject: &SubjectRef) -> Result<Vec<Restriction>, StoreError> {
        let rows = sqlx::query_as!(
            Row,
            "SELECT id, tenant_id, subject_ref, purpose, basis, since, lifted_at, lift_due_at, lift_note, external_ref \
             FROM tabula.processing_restrictions \
             WHERE tenant_id = $2 AND subject_ref = $1 AND lifted_at IS NULL \
             ORDER BY purpose",
            subject.id(),
            subject.tenant().as_str(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter().map(Restriction::try_from).collect()
    }

    async fn history_for(&self, subject: &SubjectRef) -> Result<Vec<Restriction>, StoreError> {
        let rows = sqlx::query_as!(
            Row,
            "SELECT id, tenant_id, subject_ref, purpose, basis, since, lifted_at, lift_due_at, lift_note, external_ref \
             FROM tabula.processing_restrictions \
             WHERE tenant_id = $2 AND subject_ref = $1 \
             ORDER BY since DESC, id DESC",
            subject.id(),
            subject.tenant().as_str(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter().map(Restriction::try_from).collect()
    }

    async fn is_restricted(
        &self,
        subject: &SubjectRef,
        purpose: &Purpose,
    ) -> Result<bool, StoreError> {
        let found = sqlx::query_scalar!(
            r#"SELECT EXISTS (
                 SELECT 1 FROM tabula.processing_restrictions
                 WHERE tenant_id = $1 AND purpose = $2 AND subject_ref = $3 AND lifted_at IS NULL
             ) AS "found!""#,
            subject.tenant().as_str(),
            purpose.as_str(),
            subject.id(),
        )
        .fetch_one(&self.pool)
        .await
        .map_err(backend)?;
        Ok(found)
    }

    async fn restricted_subjects(
        &self,
        tenant: &TenantId,
        purpose: &Purpose,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<SubjectRef>, StoreError> {
        let limit = check_restriction_page(limit)?;
        // `COLLATE "C"` orders by bytes, as the memory store and `after` do, whatever the
        // database's collation.
        let refs = sqlx::query_scalar!(
            r#"SELECT subject_ref FROM tabula.processing_restrictions
             WHERE tenant_id = $2 AND purpose = $1 AND lifted_at IS NULL
               AND ($3::text IS NULL OR subject_ref COLLATE "C" > $3::text COLLATE "C")
             ORDER BY subject_ref COLLATE "C"
             LIMIT $4"#,
            purpose.as_str(),
            tenant.as_str(),
            after,
            i64::from(limit),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        refs.into_iter()
            .map(|r| SubjectRef::in_tenant(tenant.clone(), r).map_err(corrupt))
            .collect()
    }
}

struct ChangeRow {
    changed_txn: i64,
    changed_seq: i64,
    id: Uuid,
    tenant_id: String,
    subject_ref: String,
    purpose: String,
    basis: String,
    since: OffsetDateTime,
    lifted_at: Option<OffsetDateTime>,
    lift_due_at: Option<OffsetDateTime>,
    lift_note: Option<String>,
    external_ref: Option<String>,
    ready: bool,
}

#[async_trait]
impl RestrictionFeed for PgJobStore {
    async fn restriction_changes(
        &self,
        tenant: Option<&TenantId>,
        after: Option<RestrictionCursor>,
        limit: u32,
    ) -> Result<RestrictionPage, StoreError> {
        let limit = check_restriction_page(limit)?;
        let (txn, seq) = after.map_or((i64::MIN, i64::MIN), RestrictionCursor::parts);
        // Only rows whose last change is older than every running transaction are handed out:
        // those can no longer be joined by a change that sorts before them. The others sort
        // last, so one more row tells whether a committed change is held back.
        let mut rows = sqlx::query_as!(
            ChangeRow,
            r#"SELECT changed_txn AS "changed_txn!", changed_seq AS "changed_seq!", id,
                      tenant_id, subject_ref, purpose, basis, since, lifted_at, lift_due_at,
                      lift_note, external_ref,
                      changed_txn < pg_snapshot_xmin(pg_current_snapshot())::text::bigint
                          AS "ready!"
               FROM tabula.processing_restrictions
               WHERE ($1::text IS NULL OR tenant_id = $1)
                 AND (changed_txn, changed_seq) > ($2, $3)
               ORDER BY changed_txn, changed_seq
               LIMIT $4"#,
            tenant.map(TenantId::as_str),
            txn,
            seq,
            i64::from(limit) + 1,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        let ready = rows
            .iter()
            .take(limit as usize)
            .take_while(|row| row.ready)
            .count();
        let held_back = ready < limit as usize && rows.len() > ready;
        rows.truncate(ready);
        let changes = rows
            .into_iter()
            .map(|row| {
                let cursor = RestrictionCursor::new(row.changed_txn, row.changed_seq);
                let restriction = Restriction::try_from(Row {
                    id: row.id,
                    tenant_id: row.tenant_id,
                    subject_ref: row.subject_ref,
                    purpose: row.purpose,
                    basis: row.basis,
                    since: row.since,
                    lifted_at: row.lifted_at,
                    lift_due_at: row.lift_due_at,
                    lift_note: row.lift_note,
                    external_ref: row.external_ref,
                })?;
                Ok(RestrictionChange {
                    cursor,
                    restriction,
                })
            })
            .collect::<Result<_, StoreError>>()?;
        Ok(RestrictionPage { changes, held_back })
    }
}
