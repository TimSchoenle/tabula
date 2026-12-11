//! Core types, state machine and traits of the data-subject-request engine.
//!
//! Holds no I/O and no knowledge of any host application; stores and hosts implement the traits
//! defined here. The integration guide is `README.md`.

pub mod artifact;
pub mod audit;
pub mod blob;
pub mod catalog;
pub mod clock;
#[cfg(feature = "describe")]
pub mod config;
pub mod deadline;
pub mod events;
pub mod fanout;
pub mod id;
pub mod keys;
pub mod ledger;
pub mod legal_hold;
pub mod model;
pub mod namespace;
pub mod placement;
pub mod profile;
pub mod rectification;
pub mod registry;
pub mod resolve;
pub mod restriction;
pub mod restriction_cache;
pub mod section;
pub mod state;
pub mod store;
pub mod ticket;

pub use artifact::{
    ArtifactStore, DeliveryFormat, NewArtifact, OrphanLock, PurgeClaim, PurgeReason,
    artifact_prefix,
};
pub use audit::{AuditAction, AuditEvent, AuditStore};
pub use blob::{
    BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, InvalidBlobKey, InvalidDownloadName,
    KeyStream, PresignGet, PresignOptions, slice_stream,
};
pub use catalog::{
    CatalogEntry, GonePolicy, InvalidSectionName, MAX_SECTION_NAME_LEN, Protocol,
    REMOTE_CLASS_PREFIX, RegisterRefusal, Registration, SectionCatalog, SectionSpec,
    apply_registration,
};
pub use clock::Clock;
pub use deadline::{
    DeadlineExtension, ExtendOutcome, ExtensionReason, InvalidReason, add_months, check_extension,
    latest_extension, statutory_deadline,
};
pub use events::{
    EndpointCursor, EndpointId, EventKind, EventOutbox, InvalidEndpointId, OutboxEvent,
    OutboxPosition, Retry,
};
pub use fanout::KeyFanout;
pub use id::{
    ArtifactId, InvalidTenantId, JobId, LeaseId, SectionName, SubjectRef, TaskId, TenantId,
    WorkerId,
};
pub use keys::{KeyError, KeyProvider, WrappedKey};
pub use ledger::{
    InvalidSubjectDigest, LedgerEntry, LedgerKey, MIN_LEDGER_KEY_BYTES, ShortLedgerKey,
    SubjectDigest,
};
pub use legal_hold::{
    Exemption, HoldBasis, HoldId, LegalHold, LegalHoldStore, MAX_HOLD_TEXT, NewHold,
    checked_hold_text,
};
pub use model::{JobKind, JobStatus, Partition, TaskClass, TaskPhase, TaskStatus};
pub use namespace::{
    InvalidIdentifiers, InvalidNamespace, MAX_IDENTIFIERS, Namespace, SubjectIdentifiers,
};
pub use placement::{
    BlobClass, BlobStores, InvalidRegion, InvalidStoreId, InvalidStores, Location, PlaceRequest,
    Placement, Region, Single, StoreId, Unplaceable,
};
#[cfg(feature = "serde")]
pub use placement::{InvalidPlacement, PlacementSettings};
pub use profile::{ProfileError, WorkerProfile};
pub use rectification::{
    InvalidRecipientId, MAX_NOTE_TEXT, MAX_NOTICE_PAGE, NewRectification, Notice, NoticeCause,
    NoticeId, NoticeOutcome, RecipientId, Rectification, RectificationId, RectificationStore,
    check_notice_page, checked_note_text, checked_settle_note,
};
pub use registry::{RegistryError, SectionRegistry};
pub use resolve::{ResolveContext, SubjectResolver};
pub use restriction::{
    InvalidPurpose, InvalidRestrictionCursor, MAX_RESTRICTION_PAGE, NewRestriction, Purpose,
    Restriction, RestrictionBasis, RestrictionChange, RestrictionCursor, RestrictionFeed,
    RestrictionId, RestrictionPage, RestrictionStore, check_restriction_page,
};
pub use restriction_cache::{RestrictionCache, RestrictionCacheError, StaleRestrictions};
pub use section::{
    EraseContext, ErasePolicy, ExportPolicy, ExtractContext, PlanContext, RowSink, Section,
    SectionEraser, SectionError, SectionErrorKind, SectionInfo,
};
pub use state::{TransitionError, job_transition, next_phase, task_transition};
pub use store::{
    BLOB_SWEEPS, BlobSweep, ClaimedTask, Completion, CreateOutcome, FailureKind, Heartbeat,
    JobPart, JobRecord, JobStore, MAX_ERROR_BYTES, NewJob, NewTask, PartRecord, ReapReport, Settle,
    StoreError, StoreTx, SubjectJob, error_text,
};
pub use ticket::{
    Deliverable, DownloadGrant, InvalidTicket, InvalidTicketDigest, MintOutcome, Minted,
    ShortTicketKey, Ticket, TicketDigest, TicketHasher, TicketScheme, TicketStore, VolumeDetails,
    VolumeRef,
};
