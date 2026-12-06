//! The conformance kit against sections that keep or break each part of the contract.

use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    EraseContext, ErasePolicy, ExportPolicy, ExtractContext, Partition, RowSink, Section,
    SectionEraser, SectionError, SectionErrorKind, SectionInfo, SubjectRef,
};
use tabula_testkit::conformance::{
    Call, ErasureReport, ExportReport, MAX_ERASE_BATCHES, Violation, check_erasure, check_export,
};
use time::OffsetDateTime;

const SUBJECT: &str = "subject-6f1c2a";

/// A way to break the contract.
#[derive(Clone, Copy, Default, PartialEq, Eq)]
enum Flaw {
    #[default]
    None,
    /// Each plan has one more partition than the last.
    GrowingPlan,
    /// Extract fails with the subject's id in the message.
    LeakyExtract,
    /// Extract fails without subject data.
    FailingExtract,
    /// Erase reports a row even when there is none left.
    EndlessErase,
    /// Erase fails once nothing is left, instead of returning 0.
    ReplayFails,
    /// Erase replaces identifiers in every row at once and keeps the rows.
    Pseudonymises,
    /// Verify answers `false` whatever is left.
    VerifyFalse,
    /// Plan never returns.
    HangingPlan,
}

/// Rows of one subject, two per partition, erased one per batch.
struct Table {
    rows: Mutex<u64>,
    pseudonymised: Mutex<bool>,
    plans: Mutex<u64>,
    flaw: Flaw,
    erase_policy: ErasePolicy,
}

impl Table {
    fn new(rows: u64, flaw: Flaw) -> Self {
        Self {
            rows: Mutex::new(rows),
            pseudonymised: Mutex::new(false),
            plans: Mutex::new(0),
            flaw,
            erase_policy: ErasePolicy::Explicit,
        }
    }

    fn rows(&self) -> u64 {
        *self.rows.lock().expect("lock")
    }
}

#[async_trait]
impl Section for Table {
    #[expect(
        clippy::unnecessary_literal_bound,
        reason = "the signature is the trait's"
    )]
    fn name(&self) -> &str {
        "orders"
    }

    fn describe(&self) -> SectionInfo {
        SectionInfo::new("test", "test", "test", "none")
    }

    fn export_policy(&self) -> ExportPolicy {
        ExportPolicy::Exported
    }

    fn erase_policy(&self) -> ErasePolicy {
        self.erase_policy.clone()
    }

    fn timeout(&self) -> Option<Duration> {
        Some(Duration::from_millis(200))
    }

    async fn plan(
        &self,
        _subject: &SubjectRef,
        _as_of: OffsetDateTime,
    ) -> Result<Vec<Partition>, SectionError> {
        if self.flaw == Flaw::HangingPlan {
            std::future::pending::<()>().await;
        }
        let extra = {
            let mut plans = self.plans.lock().expect("lock");
            *plans += 1;
            if self.flaw == Flaw::GrowingPlan {
                *plans
            } else {
                0
            }
        };
        let count = self.rows().div_ceil(2) + extra;
        Ok((0..count)
            .map(|seq| Partition {
                bounds: serde_json::json!({ "from": seq * 2 }),
                cost: 2,
            })
            .collect())
    }

    async fn extract(
        &self,
        cx: &ExtractContext<'_>,
        sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        match self.flaw {
            Flaw::LeakyExtract => {
                return Err(SectionError::transient(format!(
                    "no orders for {}",
                    cx.subject.id()
                )));
            }
            Flaw::FailingExtract => return Err(SectionError::permanent("bad bounds")),
            _ => {}
        }
        let from = cx.partition.bounds["from"].as_u64().unwrap_or(0);
        let to = self.rows().min(from + 2);
        for k in from..to {
            sink.push(serde_json::json!({ "k": k })).await?;
        }
        Ok(())
    }
}

#[async_trait]
impl SectionEraser for Table {
    #[expect(
        clippy::unnecessary_literal_bound,
        reason = "the signature is the trait's"
    )]
    fn name(&self) -> &str {
        "orders"
    }

    async fn erase(&self, _cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        let mut rows = self.rows.lock().expect("lock");
        match self.flaw {
            Flaw::EndlessErase => return Ok(1),
            Flaw::Pseudonymises => {
                let mut done = self.pseudonymised.lock().expect("lock");
                let erased = if *done { 0 } else { *rows };
                *done = true;
                return Ok(erased);
            }
            Flaw::ReplayFails if *rows == 0 => {
                return Err(SectionError::permanent("nothing to erase"));
            }
            _ => {}
        }
        if *rows == 0 {
            return Ok(0);
        }
        *rows -= 1;
        Ok(1)
    }

    async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        Ok(match self.flaw {
            Flaw::VerifyFalse => false,
            Flaw::Pseudonymises => *self.pseudonymised.lock().expect("lock"),
            _ => self.rows() == 0,
        })
    }
}

fn subject() -> SubjectRef {
    SubjectRef::new(SUBJECT).expect("subject")
}

async fn export(table: &Table) -> Result<ExportReport, Violation> {
    check_export(table, &subject(), OffsetDateTime::now_utc()).await
}

async fn erasure(table: &Table) -> Result<ErasureReport, Violation> {
    check_erasure(table, table, &subject(), OffsetDateTime::now_utc()).await
}

#[tokio::test]
async fn a_sound_section_passes() {
    let table = Table::new(5, Flaw::None);
    let report = export(&table).await.expect("conforms");
    assert_eq!((report.partitions, report.rows), (3, 5));
    let report = erasure(&table).await.expect("conforms");
    assert_eq!((report.erased, report.batches), (5, 6));
}

#[tokio::test]
async fn a_plan_that_changes_is_caught() {
    let table = Table::new(4, Flaw::GrowingPlan);
    assert_eq!(export(&table).await, Err(Violation::PlanNotDeterministic));
}

#[tokio::test]
async fn the_subject_id_in_an_error_is_caught_and_withheld() {
    let table = Table::new(4, Flaw::LeakyExtract);
    let violation = export(&table).await.expect_err("leaks");
    assert_eq!(
        violation,
        Violation::SubjectInError {
            call: Call::Extract
        }
    );
    assert!(!violation.to_string().contains(SUBJECT));
}

#[tokio::test]
async fn a_failure_is_reported_with_its_message() {
    let table = Table::new(4, Flaw::FailingExtract);
    assert_eq!(
        export(&table).await,
        Err(Violation::Failed {
            call: Call::Extract,
            kind: SectionErrorKind::Permanent,
            message: "bad bounds".to_owned()
        })
    );
}

#[tokio::test]
async fn a_hanging_call_times_out() {
    let table = Table::new(4, Flaw::HangingPlan);
    assert_eq!(
        export(&table).await,
        Err(Violation::TimedOut {
            call: Call::Plan,
            timeout: Duration::from_millis(200)
        })
    );
}

#[tokio::test]
async fn an_erase_that_never_ends_is_caught() {
    let table = Table::new(1, Flaw::EndlessErase);
    assert_eq!(
        erasure(&table).await,
        Err(Violation::EraseNeverFinished(MAX_ERASE_BATCHES))
    );
}

#[tokio::test]
async fn a_replay_that_fails_is_caught() {
    let table = Table::new(2, Flaw::ReplayFails);
    assert!(matches!(
        erasure(&table).await,
        Err(Violation::Failed {
            call: Call::Erase,
            ..
        })
    ));
}

#[tokio::test]
async fn a_verify_that_disagrees_is_caught() {
    let table = Table::new(2, Flaw::VerifyFalse);
    assert_eq!(erasure(&table).await, Err(Violation::NotErased));
}

#[tokio::test]
async fn rows_left_after_erasure_are_caught() {
    // Reports a removal while rows remain, then stops at 0 and a replay removes nothing: only
    // verify and the export afterwards can tell.
    struct Liar(Table);

    #[async_trait]
    impl SectionEraser for Liar {
        #[expect(
            clippy::unnecessary_literal_bound,
            reason = "the signature is the trait's"
        )]
        fn name(&self) -> &str {
            "orders"
        }

        async fn erase(
            &self,
            _cx: &EraseContext<'_>,
            _batch: &Partition,
        ) -> Result<u64, SectionError> {
            Ok(0)
        }

        async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
            Ok(true)
        }
    }

    let liar = Liar(Table::new(3, Flaw::None));
    assert_eq!(
        check_erasure(&liar.0, &liar, &subject(), OffsetDateTime::now_utc()).await,
        Err(Violation::RowsAfterErasure(3))
    );
}

#[tokio::test]
async fn a_pseudonymised_section_keeps_its_rows() {
    let mut table = Table::new(3, Flaw::Pseudonymises);
    table.erase_policy = ErasePolicy::RetainedPseudonymised {
        reason: "accounting".to_owned(),
    };
    // Rows stay behind, so only verify is checked, not the export afterwards.
    let report = erasure(&table).await.expect("conforms");
    assert_eq!((report.erased, report.batches), (3, 2));
    assert_eq!(table.rows(), 3);
}

#[tokio::test]
async fn an_eraser_for_another_section_is_refused() {
    struct Other;

    #[async_trait]
    impl SectionEraser for Other {
        #[expect(
            clippy::unnecessary_literal_bound,
            reason = "the signature is the trait's"
        )]
        fn name(&self) -> &str {
            "invoices"
        }

        async fn erase(
            &self,
            _cx: &EraseContext<'_>,
            _batch: &Partition,
        ) -> Result<u64, SectionError> {
            Ok(0)
        }

        async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
            Ok(true)
        }
    }

    let table = Table::new(1, Flaw::None);
    assert_eq!(
        check_erasure(&table, &Other, &subject(), OffsetDateTime::now_utc()).await,
        Err(Violation::NameMismatch {
            section: "orders".to_owned(),
            eraser: "invoices".to_owned()
        })
    );
}
