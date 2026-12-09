//! Enums and value types that describe jobs and tasks.

use std::fmt;

use serde::{Deserialize, Serialize};

/// What a job does to a subject's data.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    /// Collects the subject's data into a deliverable bundle.
    Export,
    /// Removes or pseudonymises the subject's data.
    Erase,
}

impl JobKind {
    /// Returns the stored text form.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Export => "export",
            Self::Erase => "erase",
        }
    }

    /// Parses the stored text form.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "export" => Some(Self::Export),
            "erase" => Some(Self::Erase),
            _ => None,
        }
    }
}

/// Lifecycle of a job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    /// Accepted, no task has started.
    Queued,
    /// At least one task has been claimed.
    Running,
    /// The job's work is done: an erasure has finalized, an export has assembled its volumes.
    ///
    /// For an export this does not mean the subject was told: the store sets it in the same
    /// transaction that queues the `Deliver` task, which can still be pending, retrying or
    /// failing afterwards. Track delivery through the host's own
    /// `Finisher::deliver`, not through this status.
    Succeeded,
    /// A task exhausted its attempts.
    Failed,
    /// Cancelled by the host.
    Cancelled,
}

impl JobStatus {
    /// Returns the stored text form.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Running => "running",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Parses the stored text form.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "queued" => Some(Self::Queued),
            "running" => Some(Self::Running),
            "succeeded" => Some(Self::Succeeded),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

    /// Whether no further transition is possible.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Succeeded | Self::Failed | Self::Cancelled)
    }
}

/// The stage of a job a task belongs to.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskPhase {
    /// Starts the job: an export's plan fans out one [`TaskPhase::SectionPlan`] per exported
    /// section; an erasure's plan fans out the erase tasks.
    Plan,
    /// Asks one section for its partitions. Its own task, in the section's class, so a
    /// section planned in another process is planned there.
    SectionPlan,
    /// Streams a partition into the blob store.
    Extract,
    /// Combines extracted parts into the deliverable.
    Assemble,
    /// Removes a partition of the subject's data.
    Erase,
    /// Starts an erasure's check: fans out one [`TaskPhase::SectionVerify`] per section that
    /// must be empty.
    Verify,
    /// Checks that erasure left nothing of the subject in one section. Its own task, in the
    /// section's class, like [`TaskPhase::SectionPlan`].
    SectionVerify,
    /// Hands the deliverable to the host.
    Deliver,
    /// Commits an erasure's last step in one host transaction.
    Finalize,
}

impl TaskPhase {
    /// Returns the stored text form.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Plan => "plan",
            Self::SectionPlan => "section_plan",
            Self::Extract => "extract",
            Self::Assemble => "assemble",
            Self::Erase => "erase",
            Self::Verify => "verify",
            Self::SectionVerify => "section_verify",
            Self::Deliver => "deliver",
            Self::Finalize => "finalize",
        }
    }

    /// Parses the stored text form.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "plan" => Some(Self::Plan),
            "section_plan" => Some(Self::SectionPlan),
            "extract" => Some(Self::Extract),
            "assemble" => Some(Self::Assemble),
            "erase" => Some(Self::Erase),
            "verify" => Some(Self::Verify),
            "section_verify" => Some(Self::SectionVerify),
            "deliver" => Some(Self::Deliver),
            "finalize" => Some(Self::Finalize),
            _ => None,
        }
    }

    /// Whether the phase has at most one task per job. Such a task is enqueued once, which is
    /// what the store's unique index enforces.
    #[must_use]
    pub const fn is_singleton(self) -> bool {
        matches!(
            self,
            Self::Plan | Self::Assemble | Self::Verify | Self::Deliver | Self::Finalize
        )
    }
}

/// Lifecycle of a task.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TaskStatus {
    /// Waiting to be claimed.
    Queued,
    /// Claimed by a worker holding a lease.
    Leased,
    /// Finished successfully.
    Done,
    /// Exhausted its attempts.
    Failed,
    /// Its job was cancelled or failed first.
    Cancelled,
}

impl TaskStatus {
    /// Returns the stored text form.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Leased => "leased",
            Self::Done => "done",
            Self::Failed => "failed",
            Self::Cancelled => "cancelled",
        }
    }

    /// Parses the stored text form.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "queued" => Some(Self::Queued),
            "leased" => Some(Self::Leased),
            "done" => Some(Self::Done),
            "failed" => Some(Self::Failed),
            "cancelled" => Some(Self::Cancelled),
            _ => None,
        }
    }

    /// Whether no further transition is possible.
    #[must_use]
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Done | Self::Failed | Self::Cancelled)
    }
}

/// Error returned for a [`TaskClass`] that is not a valid class name.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid task class {0:?}: expected dot-separated lowercase segments of [a-z0-9_]")]
#[non_exhaustive]
pub struct InvalidTaskClass(pub String);

/// A named scheduling class, such as `extract.light`. Hosts choose their own names; workers
/// claim only the classes in their profile.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TaskClass(String);

impl TaskClass {
    /// Maximum length in bytes.
    pub const MAX_LEN: usize = 64;

    /// Validates a class name.
    ///
    /// # Errors
    /// Returns [`InvalidTaskClass`] if the name is empty, too long, or has an empty segment or a
    /// character outside `[a-z0-9_.]`.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidTaskClass> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= Self::MAX_LEN
            && value.split('.').all(|segment| {
                !segment.is_empty()
                    && segment
                        .bytes()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
            });
        if valid {
            Ok(Self(value))
        } else {
            Err(InvalidTaskClass(value))
        }
    }

    /// Returns the class name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TaskClass {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for TaskClass {
    type Error = InvalidTaskClass;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<TaskClass> for String {
    fn from(value: TaskClass) -> Self {
        value.0
    }
}

/// A slice of a section's data that one extract or erase task works on.
///
/// `bounds` are opaque keyset bounds the section interprets; `cost` is an estimated row count
/// used to pick a task class and to keep large work away from small workers.
///
/// Bounds can hold key values of the subject's rows, which may be personal (a unique email used
/// as the paging key), so `Debug` leaves them out.
#[derive(Clone, PartialEq, Serialize, Deserialize)]
pub struct Partition {
    /// Keyset bounds, opaque to the engine.
    pub bounds: serde_json::Value,
    /// Estimated number of rows.
    pub cost: u64,
}

impl std::fmt::Debug for Partition {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Partition")
            .field("bounds", &"<redacted>")
            .field("cost", &self.cost)
            .finish()
    }
}
