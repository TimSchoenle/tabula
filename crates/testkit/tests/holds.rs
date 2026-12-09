//! The worker honours legal holds over the in-memory stores: a hold on some sections leaves
//! them, and the sections erased after them, in place; a hold on every section fails the
//! erasure before anything is erased.

use std::num::NonZeroU32;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    AuditAction, AuditStore, BlobStore, BlobStores, ClaimedTask, EraseContext, ErasePolicy,
    Exemption, ExportPolicy, ExtractContext, HoldBasis, HoldId, JobId, JobKind, JobStatus,
    JobStore, LegalHoldStore, NewHold, NewJob, Partition, PlanContext, RowSink, Section,
    SectionEraser, SectionError, SectionInfo, SectionRegistry, StoreTx, SubjectIdentifiers,
    SubjectRef, TaskClass, WorkerProfile,
};
use tabula_runtime::{Finalizer, RuntimeConfig, SystemClock, Worker};
use tabula_testkit::memory::{MemoryBlobStore, MemoryStore};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

fn class(name: &str) -> TaskClass {
    TaskClass::new(name).expect("valid class")
}

fn subject() -> SubjectRef {
    SubjectRef::new("subject-7").expect("subject")
}

/// A table of the subject's rows, erased one per batch, after the tables it names.
struct Table {
    name: &'static str,
    after: &'static [&'static str],
    cascade: bool,
    rows: AtomicU64,
}

impl Table {
    fn new(name: &'static str, after: &'static [&'static str]) -> Arc<Self> {
        Arc::new(Self {
            name,
            after,
            cascade: false,
            rows: AtomicU64::new(3),
        })
    }

    fn rows(&self) -> u64 {
        self.rows.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl Section for Table {
    fn name(&self) -> &str {
        self.name
    }

    fn describe(&self) -> SectionInfo {
        SectionInfo::new("test", "test", "test", "none")
    }

    fn export_policy(&self) -> ExportPolicy {
        ExportPolicy::Exported
    }

    fn erase_policy(&self) -> ErasePolicy {
        if self.cascade {
            ErasePolicy::Cascade
        } else {
            ErasePolicy::Explicit
        }
    }

    async fn plan(&self, _cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        Ok(Vec::new())
    }

    async fn extract(
        &self,
        _cx: &ExtractContext<'_>,
        _sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        Ok(())
    }
}

#[async_trait]
impl SectionEraser for Table {
    fn name(&self) -> &str {
        self.name
    }

    fn after(&self) -> &[&str] {
        self.after
    }

    async fn erase(&self, _cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        let taken = self
            .rows
            .try_update(Ordering::SeqCst, Ordering::SeqCst, |n| n.checked_sub(1));
        Ok(u64::from(taken.is_ok()))
    }

    async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        Ok(self.rows() == 0)
    }
}

struct Forget;

#[async_trait]
impl Finalizer for Forget {
    async fn finalize(
        &self,
        task: &ClaimedTask,
        store: &dyn JobStore,
        tx: &mut dyn StoreTx,
    ) -> Result<(), SectionError> {
        let fail = |e: tabula_core::StoreError| SectionError::transient(e.to_string());
        store.forget_subject(tx, &subject()).await.map_err(fail)?;
        store
            .complete_finalize(tx, task.id, task.lease, OffsetDateTime::now_utc())
            .await
            .map_err(fail)?;
        Ok(())
    }
}

/// `orders` stands alone; `invoices` is erased after `invoice_lines`.
struct Host {
    store: Arc<MemoryStore>,
    orders: Arc<Table>,
    invoices: Arc<Table>,
    lines: Arc<Table>,
}

impl Host {
    fn new() -> Self {
        Self {
            store: Arc::new(MemoryStore::default()),
            orders: Table::new("orders", &[]),
            invoices: Table::new("invoices", &["invoice_lines"]),
            lines: Table::new("invoice_lines", &[]),
        }
    }

    async fn place(&self, sections: Option<&[&str]>) -> HoldId {
        let store = self.store.as_ref();
        let mut tx = store.begin_holds().await.expect("begin");
        let id = store
            .place_hold(
                tx.as_mut(),
                &NewHold {
                    subject: subject(),
                    sections: sections.map(|s| s.iter().map(|&n| n.to_owned()).collect()),
                    basis: HoldBasis::LegalObligation,
                    reason: "invoices are kept for ten years".to_owned(),
                    until: None,
                    external_ref: None,
                },
                OffsetDateTime::now_utc(),
            )
            .await
            .expect("place");
        store.commit_holds(tx).await.expect("commit");
        id
    }

    /// Runs one erasure of the subject to its end.
    async fn erase(&self) -> (JobId, JobStatus, Option<String>) {
        let tables = [&self.orders, &self.invoices, &self.lines];
        let registry = SectionRegistry::new(
            tables
                .iter()
                .map(|t| Arc::clone(t) as Arc<dyn Section>)
                .collect(),
        )
        .expect("registry")
        .with_erasers(
            tables
                .iter()
                .map(|t| Arc::clone(t) as Arc<dyn SectionEraser>)
                .collect(),
        )
        .expect("erasers");
        let profile = WorkerProfile {
            classes: vec![class("control"), class("light")],
            concurrency: NonZeroU32::new(4).expect("nonzero"),
            max_task_cost: 1_000,
            lease: Duration::from_secs(5),
        };
        let config = RuntimeConfig {
            poll_max: Duration::from_millis(50),
            ..RuntimeConfig::new(class("light"), class("light"), 100)
        };
        let worker = Worker::new(
            Arc::clone(&self.store) as Arc<dyn JobStore>,
            BlobStores::single(Arc::new(MemoryBlobStore::new()) as Arc<dyn BlobStore>),
            registry,
            profile,
            Arc::new(SystemClock),
            config,
        )
        .with_finalizer(Arc::new(Forget))
        .with_legal_holds(Arc::clone(&self.store) as Arc<dyn LegalHoldStore>);
        let shutdown = CancellationToken::new();
        let run = tokio::spawn(worker.run(shutdown.clone()));

        let job = NewJob {
            id: JobId::new(),
            kind: JobKind::Erase,
            subject: Some(subject()),
            identifiers: SubjectIdentifiers::new(),
            region: None,
            external_ref: "request".to_owned(),
            priority: 0,
            deadline: None,
            as_of: OffsetDateTime::now_utc(),
            options: serde_json::json!({}),
            max_attempts: 3,
            singleton_class: class("control"),
        };
        let id = job.id;
        self.store
            .create_job(job, OffsetDateTime::now_utc())
            .await
            .expect("create");
        let record = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let record = self.store.job(id).await.expect("read").expect("job");
                if record.status.is_terminal() {
                    return record;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the job ends");
        shutdown.cancel();
        run.await.expect("worker task").expect("worker run");
        (id, record.status, record.error)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hold_on_some_sections_leaves_them_and_what_is_erased_after_them() {
    let host = Host::new();
    let hold = host.place(Some(&["invoice_lines"])).await;
    let (job, status, error) = host.erase().await;
    assert_eq!((status, error), (JobStatus::Succeeded, None));
    assert_eq!(host.orders.rows(), 0);
    assert_eq!(host.lines.rows(), 3, "held");
    assert_eq!(host.invoices.rows(), 3, "erased after a held section");

    let exempted = |section: &str| Exemption {
        section: section.to_owned(),
        hold,
        basis: HoldBasis::LegalObligation,
    };
    assert_eq!(
        host.store.exemptions(job).await.expect("exemptions"),
        vec![exempted("invoice_lines"), exempted("invoices")]
    );
    let trail = host.store.job_audit(job).await.expect("trail");
    let names: Vec<&str> = trail.iter().map(|e| e.action.name()).collect();
    assert_eq!(
        names.iter().filter(|&&n| n == "section.exempted").count(),
        2
    );
    let verified: Vec<&AuditAction> = trail
        .iter()
        .map(|e| &e.action)
        .filter(|a| matches!(a, AuditAction::SectionVerified { .. }))
        .collect();
    assert_eq!(
        verified,
        vec![&AuditAction::SectionVerified {
            section: "orders".to_owned()
        }],
        "only the erased section is verified"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hold_on_every_section_fails_the_erasure_before_anything_is_erased() {
    let host = Host::new();
    let hold = host.place(None).await;
    let (job, status, error) = host.erase().await;
    assert_eq!(status, JobStatus::Failed);
    let error = error.expect("an error");
    assert!(error.contains(&hold.to_string()), "{error}");
    assert!(error.contains("legal_obligation"), "{error}");
    assert_eq!(
        [host.orders.rows(), host.invoices.rows(), host.lines.rows()],
        [3, 3, 3]
    );
    assert_eq!(
        host.store.exemptions(job).await.expect("exemptions"),
        Vec::new()
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_released_hold_keeps_nothing() {
    let host = Host::new();
    let hold = host.place(None).await;
    let store = host.store.as_ref();
    let mut tx = store.begin_holds().await.expect("begin");
    store
        .release_hold(
            tx.as_mut(),
            hold,
            "the period ended",
            OffsetDateTime::now_utc(),
        )
        .await
        .expect("release")
        .expect("released");
    store.commit_holds(tx).await.expect("commit");
    let (_, status, _) = host.erase().await;
    assert_eq!(status, JobStatus::Succeeded);
    assert_eq!(
        [host.orders.rows(), host.invoices.rows(), host.lines.rows()],
        [0, 0, 0]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hold_on_a_cascaded_section_fails_the_erasure() {
    let mut host = Host::new();
    host.lines = Arc::new(Table {
        name: "invoice_lines",
        after: &[],
        cascade: true,
        rows: AtomicU64::new(3),
    });
    let hold = host.place(Some(&["invoice_lines"])).await;
    let (_, status, error) = host.erase().await;
    assert_eq!(status, JobStatus::Failed);
    let error = error.expect("an error");
    assert!(
        error.contains(&hold.to_string()) && error.contains("cascade"),
        "{error}"
    );
    assert_eq!(host.orders.rows(), 3, "nothing was erased");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cascaded_section_kept_only_through_after_fails_the_erasure() {
    let mut host = Host::new();
    // `invoices` is erased after the held `invoice_lines`, so the hold keeps it too; but its
    // rows go with another section's erase, which no exemption stops.
    host.invoices = Arc::new(Table {
        name: "invoices",
        after: &["invoice_lines"],
        cascade: true,
        rows: AtomicU64::new(3),
    });
    let hold = host.place(Some(&["invoice_lines"])).await;
    let (_, status, error) = host.erase().await;
    assert_eq!(status, JobStatus::Failed);
    let error = error.expect("an error");
    assert!(
        error.contains(&hold.to_string()) && error.contains("invoices"),
        "{error}"
    );
    assert_eq!(host.orders.rows(), 3, "nothing was erased");
}
