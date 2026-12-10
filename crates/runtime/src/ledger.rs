//! The blob-store copy of the erasure ledger, the keeper that keeps it complete, and the
//! re-application of recorded erasures after a database restore.
//!
//! The store's ledger table commits with each erasure, but a restore rolls it back with the rest
//! of the database. The copy lives in the blob store, which backups of the database do not
//! include: one object per entry, `ledger/<tenant>/<yyyy-mm>/<digest>.json`, written by an
//! idempotent put, so two workers never race on one object and a retry rewrites the same bytes.
//! The [`LedgerKeeper`] copies every table entry the objects lack, which heals a put that never
//! happened, and sweeps both copies once their retention ends.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use futures::TryStreamExt as _;
use tabula_core::{
    BlobError, BlobKey, BlobStore, Clock, CreateOutcome, JobId, JobStore, LedgerEntry, LedgerKey,
    NewJob, StoreError, SubjectDigest, SubjectRef, TenantId,
};
use time::{Month, OffsetDateTime};
use tokio_util::sync::CancellationToken;

/// Prefix of every ledger object.
pub const LEDGER_PREFIX: &str = "ledger";

/// Table entries read at once while copying.
const PAGE: u32 = 512;

/// A failure of the ledger's store or blob store.
#[derive(Debug, thiserror::Error)]
pub enum LedgerError {
    /// The job store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
    /// The blob store failed.
    #[error(transparent)]
    Blob(#[from] BlobError),
}

/// The `yyyy-mm` of `at`, in UTC.
fn month_of(at: OffsetDateTime) -> String {
    let at = at.to_offset(time::UtcOffset::UTC);
    format!("{:04}-{:02}", at.year(), u8::from(at.month()))
}

/// The first instant after the month `yyyy-mm`, or `None` for text that is not one.
fn month_end(month: &str) -> Option<OffsetDateTime> {
    let (year, month) = month.split_once('-')?;
    if year.len() != 4 || month.len() != 2 {
        return None;
    }
    let year: i32 = year.parse().ok()?;
    let month = Month::try_from(month.parse::<u8>().ok()?).ok()?;
    let (year, month) = if month == Month::December {
        (year + 1, Month::January)
    } else {
        (year, month.next())
    };
    Some(
        time::Date::from_calendar_date(year, month, 1)
            .ok()?
            .midnight()
            .assume_utc(),
    )
}

/// The object holding `entry`.
///
/// # Errors
/// [`BlobError::Key`], which a valid tenant and digest cannot cause.
pub fn object_for(entry: &LedgerEntry) -> Result<BlobKey, BlobError> {
    Ok(BlobKey::new(format!(
        "{LEDGER_PREFIX}/{}/{}/{}.json",
        entry.tenant,
        month_of(entry.erased_at),
        entry.digest
    ))?)
}

/// What a ledger key names: its tenant, month and digest.
fn parse_key(key: &str) -> Option<(TenantId, &str, SubjectDigest)> {
    let rest = key.strip_prefix(LEDGER_PREFIX)?.strip_prefix('/')?;
    let mut parts = rest.split('/');
    let (tenant, month, file) = (parts.next()?, parts.next()?, parts.next()?);
    if parts.next().is_some() {
        return None;
    }
    month_end(month)?;
    let digest = SubjectDigest::parse(file.strip_suffix(".json")?).ok()?;
    Some((TenantId::new(tenant).ok()?, month, digest))
}

/// The ledger objects in a blob store.
#[derive(Clone)]
pub struct BlobLedger {
    blobs: Arc<dyn BlobStore>,
}

impl BlobLedger {
    /// The ledger in `blobs`. It may share a store with exports: exports live under `jobs/`,
    /// the ledger under `ledger/`, and the sweeper's orphan pass only looks under `jobs/`.
    #[must_use]
    pub fn new(blobs: Arc<dyn BlobStore>) -> Self {
        Self { blobs }
    }

    /// Every ledger object's key, sorted. Keys that do not fit the layout are left out.
    ///
    /// # Errors
    /// The blob store's.
    pub async fn objects(&self) -> Result<Vec<BlobKey>, BlobError> {
        let prefix = BlobKey::new(LEDGER_PREFIX)?;
        // Every object, however recent: a put racing this listing may be missed, and the
        // keeper's next pass copies it again.
        let far = OffsetDateTime::now_utc() + time::Duration::days(1);
        let mut keys: Vec<BlobKey> = self
            .blobs
            .list_before(&prefix, far)
            .await?
            .try_collect()
            .await?;
        keys.retain(|key| parse_key(key.as_str()).is_some());
        keys.sort();
        Ok(keys)
    }

    /// Every recorded `(tenant, digest)`, read from the object names alone.
    ///
    /// # Errors
    /// The blob store's.
    pub async fn recorded(&self) -> Result<BTreeSet<(TenantId, SubjectDigest)>, BlobError> {
        Ok(self
            .objects()
            .await?
            .iter()
            .filter_map(|key| parse_key(key.as_str()))
            .map(|(tenant, _, digest)| (tenant, digest))
            .collect())
    }

    /// Every entry, read from the objects. An object whose body does not parse, or does not
    /// match its name, is skipped and logged: its name alone still counts in
    /// [`BlobLedger::recorded`].
    ///
    /// # Errors
    /// The blob store's, other than an object deleted while listing.
    pub async fn entries(&self) -> Result<Vec<LedgerEntry>, BlobError> {
        let mut entries = Vec::new();
        for key in self.objects().await? {
            let body = match self.blobs.get_stream(&key).await {
                Ok(body) => body,
                Err(BlobError::NotFound(_)) => continue,
                Err(error) => return Err(error),
            };
            let chunks: Vec<Bytes> = body.try_collect().await?;
            match serde_json::from_slice::<LedgerEntry>(&chunks.concat()) {
                Ok(entry) if object_for(&entry).is_ok_and(|k| k == key) => entries.push(entry),
                Ok(_) => {
                    tracing::warn!(object = %key, "tabula ledger entry does not match its name");
                }
                Err(error) => {
                    tracing::warn!(object = %key, %error, "tabula skipped an unreadable ledger entry");
                }
            }
        }
        Ok(entries)
    }

    /// Writes `entry`'s object. Writing it again writes the same bytes.
    ///
    /// # Errors
    /// The blob store's.
    pub async fn append(&self, entry: &LedgerEntry) -> Result<(), BlobError> {
        let body = Bytes::from(
            serde_json::to_vec(entry).map_err(|e| BlobError::Io(std::io::Error::other(e)))?,
        );
        self.blobs
            .put_stream(
                &object_for(entry)?,
                Box::pin(futures::stream::once(async move { Ok(body) })),
            )
            .await?;
        Ok(())
    }

    /// Deletes every object of a month that ended before `cutoff`, returning how many went.
    ///
    /// # Errors
    /// The blob store's.
    pub async fn sweep(&self, cutoff: OffsetDateTime) -> Result<u64, BlobError> {
        let mut deleted = 0;
        for key in self.objects().await? {
            let expired = parse_key(key.as_str())
                .and_then(|(_, month, _)| month_end(month))
                .is_some_and(|end| end <= cutoff);
            if expired {
                self.blobs.delete(&key).await?;
                deleted += 1;
            }
        }
        Ok(deleted)
    }
}

/// What one [`LedgerKeeper`] pass changed.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct LedgerReport {
    /// Table entries copied into objects.
    pub copied: usize,
    /// Expired table entries deleted.
    pub swept_entries: u64,
    /// Expired objects deleted.
    pub swept_objects: u64,
}

/// Keeps the blob copy of the ledger complete and both copies within their retention.
///
/// Safe to run in any number of processes: every write is idempotent.
pub struct LedgerKeeper {
    store: Arc<dyn JobStore>,
    ledger: BlobLedger,
    clock: Arc<dyn Clock>,
    retention: Duration,
    interval: Duration,
}

impl LedgerKeeper {
    /// A keeper that copies `store`'s ledger into `ledger` every `interval` and drops entries
    /// older than `retention`.
    #[must_use]
    pub fn new(
        store: Arc<dyn JobStore>,
        ledger: BlobLedger,
        clock: Arc<dyn Clock>,
        retention: Duration,
        interval: Duration,
    ) -> Self {
        Self {
            store,
            ledger,
            clock,
            retention,
            interval,
        }
    }

    /// One pass: copy what the objects lack, then sweep both copies.
    ///
    /// Copying comes first, and an entry counts as copied only under its own object (tenant,
    /// month and digest), so an older object of the same subject that is about to be swept never
    /// stands in for a newer entry.
    ///
    /// # Errors
    /// The first store or blob-store failure; the next pass retries.
    pub async fn pass(&self) -> Result<LedgerReport, LedgerError> {
        let now = self.clock.now();
        let cutoff = now - self.retention;
        let objects: BTreeSet<BlobKey> = self.ledger.objects().await?.into_iter().collect();
        let mut report = LedgerReport::default();
        let mut after: Option<LedgerEntry> = None;
        loop {
            let page = self.store.erasures(after.as_ref(), PAGE).await?;
            for entry in &page {
                if !objects.contains(&object_for(entry)?) {
                    self.ledger.append(entry).await?;
                    report.copied += 1;
                }
            }
            match page.last() {
                Some(last) if page.len() == usize::try_from(PAGE).unwrap_or(usize::MAX) => {
                    after = Some(last.clone());
                }
                _ => break,
            }
        }
        report.swept_entries = self.store.sweep_erasures(cutoff).await?;
        report.swept_objects = self.ledger.sweep(cutoff).await?;
        Ok(report)
    }

    /// Runs a pass every interval until `shutdown`.
    pub async fn run(&self, shutdown: CancellationToken) {
        while !shutdown.is_cancelled() {
            // A pass cut short loses nothing: the next one repeats what it did not finish.
            let outcome = tokio::select! {
                () = shutdown.cancelled() => return,
                outcome = self.pass() => outcome,
            };
            match outcome {
                Ok(report) if report != LedgerReport::default() => tracing::info!(
                    copied = report.copied,
                    swept_entries = report.swept_entries,
                    swept_objects = report.swept_objects,
                    "tabula kept the erasure ledger"
                ),
                Ok(_) => {}
                Err(error) => tracing::warn!(%error, "tabula erasure ledger pass failed"),
            }
            tokio::select! {
                () = shutdown.cancelled() => return,
                () = tokio::time::sleep(self.interval) => {}
            }
        }
    }
}

/// What [`reapply_erasures`] did.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ReapplyReport {
    /// Entries in the blob ledger.
    pub ledger_entries: usize,
    /// Candidates found in the ledger, and the erasure jobs queued for them.
    pub queued: Vec<JobId>,
    /// Candidates found in the ledger whose erasure is already running; nothing was done.
    pub already_erasing: Vec<JobId>,
}

/// Queues an erasure for every subject among `candidates` that the blob ledger names: after a
/// restore brought them back, they are erased again.
///
/// `candidates` are the subjects the host holds data of, such as every account id; only their
/// digests are compared, so the ledger never has to name anyone. `job` builds each erasure job
/// (its id, class and limits); its subject must be the candidate. Safe to run again: a subject
/// already being erased is counted, not queued twice. Once that erasure finished, another run
/// queues it again: run this once per restore.
///
/// The queued erasures plan from the legal holds in the restored database, which lacks every
/// hold placed after the backup was taken. Place those holds again before calling this (the
/// host received each as a `hold.placed` event), or the erasures remove what they keep.
///
/// # Errors
/// The first blob-store or store failure; subjects queued before it stay queued.
pub async fn reapply_erasures(
    store: &dyn JobStore,
    ledger: &BlobLedger,
    key: &LedgerKey,
    candidates: impl IntoIterator<Item = SubjectRef>,
    job: impl Fn(SubjectRef) -> NewJob,
    now: OffsetDateTime,
) -> Result<ReapplyReport, LedgerError> {
    let recorded = ledger.recorded().await?;
    let mut report = ReapplyReport {
        ledger_entries: recorded.len(),
        ..ReapplyReport::default()
    };
    if recorded.is_empty() {
        return Ok(report);
    }
    for subject in candidates {
        if !recorded.contains(&(subject.tenant().clone(), key.digest(&subject))) {
            continue;
        }
        let new = job(subject);
        let id = new.id;
        match store.create_job_unless_active(new, now).await? {
            CreateOutcome::Created => report.queued.push(id),
            CreateOutcome::Active(active) => report.already_erasing.push(active),
        }
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    fn entry(at: OffsetDateTime) -> LedgerEntry {
        LedgerEntry {
            tenant: TenantId::new("acme").expect("tenant"),
            digest: SubjectDigest::parse("0f".repeat(32)).expect("digest"),
            job: JobId::new(),
            erased_at: at,
        }
    }

    #[test]
    fn an_object_is_named_by_tenant_month_and_digest() {
        let entry = entry(datetime!(2026-12-31 23:59 -01:00));
        let key = object_for(&entry).expect("key");
        assert_eq!(
            key.as_str(),
            format!("ledger/acme/2027-01/{}.json", "0f".repeat(32))
        );
        let (tenant, month, digest) = parse_key(key.as_str()).expect("parses");
        assert_eq!(
            (tenant, month, digest),
            (entry.tenant, "2027-01", entry.digest)
        );
        assert_eq!(month_end("2026-12"), Some(datetime!(2027-01-01 0:00 UTC)));
        for stray in [
            "ledger/acme/2026-13/x.json",
            "ledger/acme/2026-12/short.json",
            "ledger/2026-12/x.json",
            "ledger/acme/2026-12/a/b.json",
        ] {
            assert!(parse_key(stray).is_none(), "{stray}");
        }
    }
}
