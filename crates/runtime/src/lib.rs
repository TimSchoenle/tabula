//! Worker runtime for the data-subject-request engine: profiles, claims, heartbeats, retries and
//! shutdown.
//!
//! A [`Worker`] claims tasks matching its [`tabula_core::WorkerProfile`] from a
//! [`tabula_core::JobStore`], runs each phase (plan, section plan, extract, assemble, erase, verify,
//! deliver, finalize) through the host's sections, [`Finisher`] and [`Finalizer`], and keeps its lease
//! alive while it works. The [`Sweeper`] deletes expired deliverables and orphaned blobs, and the [`LedgerKeeper`] keeps
//! the erasure ledger's blob copy complete. The
//! integration guide is `README.md`.

mod extract;
mod ledger;
pub mod metrics;
mod sweeper;
mod worker;

pub use ledger::{
    BlobLedger, LEDGER_PREFIX, LedgerError, LedgerKeeper, LedgerReport, ReapplyReport, object_for,
    reapply_erasures,
};
pub use sweeper::{
    InvalidSweeperConfig, MIN_ORPHAN_GRACE, PurgeAudit, SweepError, SweepReport, Sweeper,
    SweeperConfig,
};
pub use worker::{
    ExternalFinalizer, Finalizer, Finisher, InvalidRuntimeConfig, PlanGate, RuntimeConfig,
    SystemClock, Worker, WorkerError,
};
