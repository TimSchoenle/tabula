//! Core types, state machine and traits of the data-subject-request engine.
//!
//! Holds no I/O and no knowledge of any host application; stores and hosts implement the traits
//! defined here.

pub mod blob;
pub mod clock;
pub mod id;
pub mod model;
pub mod profile;
pub mod registry;
pub mod section;
pub mod state;
pub mod store;

pub use blob::{BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, InvalidBlobKey};
pub use clock::Clock;
pub use id::{JobId, LeaseId, SectionName, SubjectRef, TaskId, WorkerId};
pub use model::{JobKind, JobStatus, Partition, TaskClass, TaskPhase, TaskStatus};
pub use profile::{ProfileError, WorkerProfile};
pub use registry::{RegistryError, SectionRegistry};
pub use section::{
    ErasePolicy, ExportPolicy, RowSink, Section, SectionEraser, SectionError, SectionErrorKind,
    SectionInfo,
};
pub use state::{TransitionError, job_transition, next_phase, task_transition};
pub use store::{
    BLOB_SWEEPS, BlobSweep, ClaimedTask, Completion, FailureKind, Heartbeat, JobRecord, JobStore,
    NewJob, NewTask, PartRecord, ReapReport, Settle, StoreError,
};
