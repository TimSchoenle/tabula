//! Legal holds: the Postgres [`LegalHoldStore`].

use async_trait::async_trait;
use tabula_core::{
    Exemption, HoldBasis, HoldId, JobId, LeaseId, LegalHold, LegalHoldStore, NewHold, StoreError,
    StoreTx, SubjectRef, TaskId, TenantId, checked_hold_text,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{PgJobStore, TxRole, backend, corrupt};

struct Row {
    id: Uuid,
    tenant_id: String,
    subject_ref: String,
    sections: Option<Vec<String>>,
    basis: String,
    reason: String,
    until: Option<OffsetDateTime>,
    external_ref: Option<String>,
    placed_at: OffsetDateTime,
    released_at: Option<OffsetDateTime>,
    release_note: Option<String>,
}

fn basis(value: &str) -> Result<HoldBasis, StoreError> {
    HoldBasis::parse(value).ok_or_else(|| corrupt(format!("hold basis {value:?}")))
}

impl TryFrom<Row> for LegalHold {
    type Error = StoreError;

    fn try_from(row: Row) -> Result<Self, StoreError> {
        Ok(Self {
            id: HoldId::from_uuid(row.id),
            subject: SubjectRef::in_tenant(
                TenantId::new(row.tenant_id).map_err(corrupt)?,
                row.subject_ref,
            )
            .map_err(corrupt)?,
            sections: row.sections.map(|sections| sections.into_iter().collect()),
            basis: basis(&row.basis)?,
            reason: row.reason,
            until: row.until,
            external_ref: row.external_ref,
            placed_at: row.placed_at,
            released_at: row.released_at,
            release_note: row.release_note,
        })
    }
}

#[async_trait]
impl LegalHoldStore for PgJobStore {
    async fn begin_holds(&self) -> Result<Box<dyn StoreTx>, StoreError> {
        let tx = self.pool.begin().await.map_err(backend)?;
        Ok(Box::new(self.begin_tx(tx, TxRole::Hold)))
    }

    async fn commit_holds(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError> {
        let store_tx = self.own_boxed_tx(tx, TxRole::Hold)?;
        store_tx.tx.commit().await.map_err(backend)
    }

    async fn place_hold(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewHold,
        at: OffsetDateTime,
    ) -> Result<HoldId, StoreError> {
        new.check(at)?;
        let tx = self.own_tx(tx)?;
        let id = HoldId::new();
        let sections: Option<Vec<String>> =
            new.sections.as_ref().map(|s| s.iter().cloned().collect());
        sqlx::query!(
            "INSERT INTO tabula.legal_holds \
                 (id, tenant_id, subject_ref, sections, basis, reason, until, external_ref, placed_at) \
             VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            id.as_uuid(),
            new.subject.tenant().as_str(),
            new.subject.id(),
            sections.as_deref(),
            new.basis.as_str(),
            new.reason.trim(),
            new.until,
            new.external_ref.as_deref(),
            at,
        )
        .execute(&mut *tx.tx)
        .await
        .map_err(backend)?;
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
        let tx = self.own_tx(tx)?;
        let row = sqlx::query_as!(
            Row,
            "UPDATE tabula.legal_holds \
             SET released_at = GREATEST($2, placed_at), release_note = $3 \
             WHERE id = $1 AND released_at IS NULL \
             RETURNING id, tenant_id, subject_ref, sections, basis, reason, until, external_ref, \
                       placed_at, released_at, release_note",
            id.as_uuid(),
            at,
            note,
        )
        .fetch_optional(&mut *tx.tx)
        .await
        .map_err(backend)?;
        row.map(LegalHold::try_from).transpose()
    }

    async fn hold(&self, id: HoldId) -> Result<Option<LegalHold>, StoreError> {
        let row = sqlx::query_as!(
            Row,
            "SELECT id, tenant_id, subject_ref, sections, basis, reason, until, external_ref, \
                    placed_at, released_at, release_note \
             FROM tabula.legal_holds WHERE id = $1",
            id.as_uuid(),
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(LegalHold::try_from).transpose()
    }

    async fn active_holds(
        &self,
        subject: &SubjectRef,
        at: OffsetDateTime,
    ) -> Result<Vec<LegalHold>, StoreError> {
        let rows = sqlx::query_as!(
            Row,
            "SELECT id, tenant_id, subject_ref, sections, basis, reason, until, external_ref, \
                    placed_at, released_at, release_note \
             FROM tabula.legal_holds \
             WHERE tenant_id = $1 AND subject_ref = $2 AND released_at IS NULL \
               AND (until IS NULL OR until > $3) \
             ORDER BY placed_at, id",
            subject.tenant().as_str(),
            subject.id(),
            at,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter().map(LegalHold::try_from).collect()
    }

    async fn record_exemptions(
        &self,
        task: TaskId,
        lease: LeaseId,
        exemptions: &[Exemption],
        at: OffsetDateTime,
    ) -> Result<bool, StoreError> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let Some(job) = sqlx::query_scalar!(
            "SELECT job_id FROM tabula.tasks WHERE id = $1",
            task.as_uuid(),
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?
        else {
            return Ok(false);
        };
        // Job first, then task, the order `complete` locks them in. The job lock makes two
        // attempts replace each other's rows in turn; the task lock keeps the lease from moving
        // to another attempt until this one commits.
        let tenant = sqlx::query_scalar!(
            "SELECT tenant_id FROM tabula.jobs WHERE id = $1 FOR UPDATE",
            job,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(backend)?;
        let owned = sqlx::query_scalar!(
            "SELECT 1 AS \"one!\" FROM tabula.tasks \
             WHERE id = $1 AND lease_id = $2 AND status = 'leased' FOR SHARE",
            task.as_uuid(),
            lease.as_uuid(),
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(backend)?;
        if owned.is_none() {
            return Ok(false);
        }
        sqlx::query!(
            "DELETE FROM tabula.erasure_exemptions WHERE job_id = $1",
            job,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        let sections: Vec<String> = exemptions.iter().map(|e| e.section.clone()).collect();
        let holds: Vec<Uuid> = exemptions.iter().map(|e| e.hold.as_uuid()).collect();
        let bases: Vec<String> = exemptions
            .iter()
            .map(|e| e.basis.as_str().to_owned())
            .collect();
        sqlx::query!(
            "INSERT INTO tabula.erasure_exemptions \
                 (job_id, tenant_id, section, hold_id, basis, recorded_at) \
             SELECT $1, $2, section, hold_id, basis, $6 \
             FROM UNNEST($3::text[], $4::uuid[], $5::text[]) AS e(section, hold_id, basis)",
            job,
            tenant,
            &sections,
            &holds,
            &bases,
            at,
        )
        .execute(&mut *tx)
        .await
        .map_err(backend)?;
        tx.commit().await.map_err(backend)?;
        Ok(true)
    }

    async fn exemptions(&self, job: JobId) -> Result<Vec<Exemption>, StoreError> {
        let rows = sqlx::query!(
            "SELECT section, hold_id, basis FROM tabula.erasure_exemptions \
             WHERE job_id = $1 ORDER BY section",
            job.as_uuid(),
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        rows.into_iter()
            .map(|row| {
                Ok(Exemption {
                    section: row.section,
                    hold: HoldId::from_uuid(row.hold_id),
                    basis: basis(&row.basis)?,
                })
            })
            .collect()
    }
}
