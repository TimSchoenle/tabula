//! The erasure ledger's blob copy, its keeper and the re-application after a restore, over the
//! in-memory stores.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use secrecy::SecretBox;
use tabula_core::{
    Clock, JobId, JobKind, JobStore, LedgerEntry, LedgerKey, NewJob, SubjectIdentifiers,
    SubjectRef, TaskClass, TenantId, WorkerId, WorkerProfile,
};
use tabula_runtime::{BlobLedger, LedgerKeeper, reapply_erasures};
use tabula_testkit::memory::{MemoryBlobStore, MemoryStore};
use time::OffsetDateTime;
use time::macros::datetime;

struct FixedClock(Mutex<OffsetDateTime>);

impl FixedClock {
    fn set(&self, at: OffsetDateTime) {
        *self.0.lock().expect("clock") = at;
    }
}

impl Clock for FixedClock {
    fn now(&self) -> OffsetDateTime {
        *self.0.lock().expect("clock")
    }
}

fn key() -> LedgerKey {
    LedgerKey::new(SecretBox::new(vec![7u8; 32].into_boxed_slice())).expect("a long enough key")
}

fn class() -> TaskClass {
    TaskClass::new("control").expect("class")
}

fn erasure(subject: SubjectRef) -> NewJob {
    NewJob {
        id: JobId::new(),
        kind: JobKind::Erase,
        subject: Some(subject),
        identifiers: SubjectIdentifiers::new(),
        region: None,
        external_ref: "restore".to_owned(),
        priority: 0,
        deadline: None,
        as_of: datetime!(2027-03-01 0:00 UTC),
        options: serde_json::json!({}),
        max_attempts: 3,
        singleton_class: class(),
    }
}

/// Erases `subject` through to the finalize commit, recording it in the store's ledger.
async fn erase(store: &MemoryStore, key: &LedgerKey, subject: &SubjectRef, at: OffsetDateTime) {
    let profile = WorkerProfile {
        classes: vec![class()],
        concurrency: std::num::NonZeroU32::MIN,
        max_task_cost: 10,
        lease: Duration::from_secs(10),
    };
    let worker = WorkerId::new("w").expect("worker");
    let job = erasure(subject.clone());
    let id = job.id;
    store.create_job(job, at).await.expect("create");
    for _ in 0..2 {
        let task = store
            .claim(&worker, &profile, at)
            .await
            .expect("claim")
            .expect("task");
        store
            .complete(task.id, task.lease, tabula_core::Completion::default(), at)
            .await
            .expect("complete");
    }
    let finalize = store
        .claim(&worker, &profile, at)
        .await
        .expect("claim")
        .expect("finalize");
    let mut tx = JobStore::begin(store).await.expect("begin");
    let entry = LedgerEntry {
        tenant: subject.tenant().clone(),
        digest: key.digest(subject),
        job: id,
        erased_at: at,
    };
    store
        .record_erasure(tx.as_mut(), &entry)
        .await
        .expect("record");
    store
        .complete_finalize(tx.as_mut(), finalize.id, finalize.lease, at)
        .await
        .expect("finalize");
    JobStore::commit(store, tx).await.expect("commit");
}

#[tokio::test]
async fn the_keeper_copies_the_ledger_once_and_sweeps_it_after_its_retention() {
    let store = Arc::new(MemoryStore::default());
    let blobs = Arc::new(MemoryBlobStore::new());
    let ledger = BlobLedger::new(blobs);
    let clock = Arc::new(FixedClock(Mutex::new(datetime!(2027-03-10 0:00 UTC))));
    let key = key();
    let acme = TenantId::new("acme").expect("tenant");
    erase(
        &store,
        &key,
        &SubjectRef::new("u1").expect("subject"),
        datetime!(2027-01-15 0:00 UTC),
    )
    .await;
    erase(
        &store,
        &key,
        &SubjectRef::in_tenant(acme, "u2").expect("subject"),
        datetime!(2027-03-05 0:00 UTC),
    )
    .await;

    let keeper = LedgerKeeper::new(
        Arc::clone(&store) as Arc<dyn JobStore>,
        ledger.clone(),
        Arc::clone(&clock) as Arc<dyn Clock>,
        Duration::from_hours(24 * 365),
        Duration::from_secs(60),
    );
    let first = keeper.pass().await.expect("pass");
    assert_eq!(first.copied, 2);
    assert_eq!(ledger.objects().await.expect("objects").len(), 2);
    // Objects list by name, the table by time: compare them in one order.
    let mut entries = ledger.entries().await.expect("entries");
    entries.sort_by_key(|e| e.erased_at);
    assert_eq!(entries, store.erasures(None, 10).await.expect("table"));
    assert_eq!(
        keeper.pass().await.expect("pass").copied,
        0,
        "a copy is made once"
    );

    // A year after the first erasure's month ended, it leaves both copies; the second stays.
    clock.set(datetime!(2028-02-01 0:00 UTC));
    let swept = keeper.pass().await.expect("pass");
    assert_eq!((swept.swept_entries, swept.swept_objects), (1, 1));
    assert_eq!(ledger.objects().await.expect("objects").len(), 1);
    assert_eq!(store.erasures(None, 10).await.expect("table").len(), 1);
}

#[tokio::test]
async fn erasures_are_queued_again_for_subjects_a_restore_brought_back() {
    let key = key();
    let blobs = Arc::new(MemoryBlobStore::new());
    let ledger = BlobLedger::new(blobs);
    let gone = SubjectRef::new("gone").expect("subject");
    let kept = SubjectRef::new("kept").expect("subject");
    let other_tenant =
        SubjectRef::in_tenant(TenantId::new("acme").expect("tenant"), "gone").expect("subject");
    {
        let before = MemoryStore::default();
        erase(&before, &key, &gone, datetime!(2027-02-01 0:00 UTC)).await;
        let copy = LedgerKeeper::new(
            Arc::new(before) as Arc<dyn JobStore>,
            ledger.clone(),
            Arc::new(FixedClock(Mutex::new(datetime!(2027-02-02 0:00 UTC)))),
            Duration::from_hours(24 * 365),
            Duration::from_secs(60),
        );
        assert_eq!(copy.pass().await.expect("pass").copied, 1);
    }

    // The restored database has no ledger rows and no jobs; the blob copy survived.
    let restored = MemoryStore::default();
    let now = datetime!(2027-03-01 0:00 UTC);
    let candidates = || [gone.clone(), kept.clone(), other_tenant.clone()];
    let report = reapply_erasures(&restored, &ledger, &key, candidates(), erasure, now)
        .await
        .expect("reapply");
    assert_eq!(report.ledger_entries, 1);
    assert_eq!(
        report.queued.len(),
        1,
        "only the erased subject, in its own tenant"
    );
    assert_eq!(report.already_erasing, Vec::<JobId>::new());
    assert_eq!(
        restored
            .active_job(JobKind::Erase, &gone)
            .await
            .expect("active"),
        Some(report.queued[0])
    );

    let again = reapply_erasures(&restored, &ledger, &key, candidates(), erasure, now)
        .await
        .expect("reapply");
    assert_eq!(
        again.queued,
        Vec::<JobId>::new(),
        "a second run queues nothing twice"
    );
    assert_eq!(again.already_erasing, report.queued);
}
