//! Worker runtime for the data-subject-request engine: profiles, claims, heartbeats, retries and
//! shutdown.
//!
//! A [`Worker`] claims tasks matching its [`tabula_core::WorkerProfile`] from a
//! [`tabula_core::JobStore`], runs each phase (plan, section plan, extract, assemble, erase, verify,
//! deliver, finalize) through the host's sections, [`Finisher`] and [`Finalizer`], and keeps its lease
//! alive while it works. The [`Sweeper`] deletes expired deliverables and orphaned blobs. The
//! integration guide is `README.md`.

mod extract;
pub mod metrics;
mod sweeper;
mod worker;

pub use sweeper::{PurgeAudit, SweepError, SweepReport, Sweeper, SweeperConfig};
pub use worker::{Finalizer, Finisher, RuntimeConfig, SystemClock, Worker, WorkerError};
