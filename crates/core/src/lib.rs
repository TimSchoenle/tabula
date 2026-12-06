//! Core types, state machine and traits of the data-subject-request engine.
//!
//! Holds no I/O and no knowledge of any host application; stores and hosts implement the traits
//! defined here. The integration guide is `README.md`.

pub mod artifact;
pub mod blob;
pub mod clock;
pub mod id;
pub mod keys;
pub mod model;
pub mod namespace;
pub mod profile;
pub mod registry;
pub mod restriction;
pub mod section;
pub mod state;
pub mod store;
pub mod ticket;

pub use artifact::{
    ArtifactStore, NewArtifact, OrphanLock, PurgeClaim, PurgeReason, artifact_prefix,
};
pub use blob::{
    BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, InvalidBlobKey, KeyStream, slice_stream,
};
pub use clock::Clock;
pub use id::{
    ArtifactId, InvalidTenantId, JobId, LeaseId, SectionName, SubjectRef, TaskId, TenantId,
    WorkerId,
};
pub use keys::{KeyError, KeyProvider, WrappedKey};
pub use model::{JobKind, JobStatus, Partition, TaskClass, TaskPhase, TaskStatus};
pub use namespace::{
    InvalidIdentifiers, InvalidNamespace, MAX_IDENTIFIERS, Namespace, SubjectIdentifiers,
};
pub use profile::{ProfileError, WorkerProfile};
pub use registry::{RegistryError, SectionRegistry};
pub use restriction::{
    InvalidPurpose, NewRestriction, Purpose, Restriction, RestrictionBasis, RestrictionId,
    RestrictionStore,
};
pub use section::{
    EraseContext, ErasePolicy, ExportPolicy, ExtractContext, PlanContext, RowSink, Section,
    SectionEraser, SectionError, SectionErrorKind, SectionInfo,
};
pub use state::{TransitionError, job_transition, next_phase, task_transition};
pub use store::{
    BLOB_SWEEPS, BlobSweep, ClaimedTask, Completion, CreateOutcome, FailureKind, Heartbeat,
    JobPart, JobRecord, JobStore, NewJob, NewTask, PartRecord, ReapReport, Settle, StoreError,
    StoreTx,
};
pub use ticket::{
    DownloadGrant, InvalidTicket, InvalidTicketDigest, MintOutcome, Minted, ShortTicketKey, Ticket,
    TicketDigest, TicketHasher, TicketScheme, TicketStore, VolumeRef,
};
