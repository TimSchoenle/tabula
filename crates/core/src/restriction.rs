//! Processing restrictions (GDPR Art. 18) and objections (Art. 21): which purposes a subject's
//! data may no longer be used for, and the store that records them.
//!
//! The engine knows no purposes of its own. A host names them with [`Purpose`] and decides what
//! each one stops; the store only records which are in force for whom, so every processing site
//! can join against that record instead of asking per subject.

use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::id::{SubjectRef, TenantId};
use crate::store::{StoreError, StoreTx};

/// Longest accepted purpose, in bytes.
const MAX_PURPOSE: usize = 64;

/// Error returned for a purpose name the engine will not store.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid purpose {0:?}: dot-separated segments of `[a-z0-9_-]`, at most 64 bytes")]
pub struct InvalidPurpose(String);

/// A host-defined processing purpose, such as `recsys.profiling`: dot-separated segments of
/// lowercase letters, digits, `_` and `-`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Purpose(String);

impl Purpose {
    /// Validates a purpose name.
    ///
    /// # Errors
    /// [`InvalidPurpose`] for an empty or overlong name, an empty segment, or a character outside
    /// `[a-z0-9_-]` other than the `.` between segments.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidPurpose> {
        let value = value.into();
        let segment_ok = |s: &str| {
            !s.is_empty()
                && s.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-')
                })
        };
        if value.len() <= MAX_PURPOSE && value.split('.').all(segment_ok) {
            Ok(Self(value))
        } else {
            Err(InvalidPurpose(value))
        }
    }

    /// The purpose name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Purpose {
    type Error = InvalidPurpose;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Purpose> for String {
    fn from(value: Purpose) -> Self {
        value.0
    }
}

impl fmt::Display for Purpose {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Which right a restriction rests on. Recorded so the subject and the operator can tell them
/// apart; what each one stops, and whether it also deletes data, is the host's to decide.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RestrictionBasis {
    /// Art. 18: the data is kept but not used.
    Restriction,
    /// Art. 21: the subject objected; the processing stops.
    Objection,
}

impl RestrictionBasis {
    /// The stored spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Restriction => "restriction",
            Self::Objection => "objection",
        }
    }

    /// Parses the stored spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "restriction" => Some(Self::Restriction),
            "objection" => Some(Self::Objection),
            _ => None,
        }
    }
}

/// Identifier of one restriction.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RestrictionId(Uuid);

impl RestrictionId {
    /// A new, time-ordered id.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Wraps a stored id.
    #[must_use]
    pub const fn from_uuid(id: Uuid) -> Self {
        Self(id)
    }

    /// The id as a UUID.
    #[must_use]
    pub const fn as_uuid(self) -> Uuid {
        self.0
    }
}

impl Default for RestrictionId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for RestrictionId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// A restriction to record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NewRestriction {
    /// Whose data.
    pub subject: SubjectRef,
    /// What it may no longer be used for.
    pub purpose: Purpose,
    /// The right it rests on.
    pub basis: RestrictionBasis,
    /// The host's request id, opaque to the engine.
    pub external_ref: Option<String>,
}

/// A recorded restriction, in force until `lifted_at`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Restriction {
    /// Its id.
    pub id: RestrictionId,
    /// Whose data.
    pub subject: SubjectRef,
    /// What it may no longer be used for.
    pub purpose: Purpose,
    /// The right it rests on.
    pub basis: RestrictionBasis,
    /// When it took effect.
    pub since: OffsetDateTime,
    /// When it was lifted, `None` while in force.
    pub lifted_at: Option<OffsetDateTime>,
    /// When a lift announced to the subject takes effect, `None` unless one is scheduled. Still
    /// in force until then.
    pub lift_due_at: Option<OffsetDateTime>,
    /// Why it was, or will be, lifted.
    pub lift_note: Option<String>,
    /// The host's request id.
    pub external_ref: Option<String>,
}

impl Restriction {
    /// Whether it is still in force.
    #[must_use]
    pub const fn is_active(&self) -> bool {
        self.lifted_at.is_none()
    }
}

/// Records restrictions and answers which are in force.
///
/// Writes take a [`StoreTx`] from [`RestrictionStore::begin`], so a host can commit them with its
/// own record of the request they answer, or not at all.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when storage fails, and [`StoreError::Corrupt`]
/// for a stored value that does not parse or a transaction this store did not open.
#[async_trait]
pub trait RestrictionStore: Send + Sync {
    /// Opens a transaction for restrictions and the host's own writes.
    async fn begin(&self) -> Result<Box<dyn StoreTx>, StoreError>;

    /// Commits a transaction from [`Self::begin`].
    async fn commit(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError>;

    /// Puts `new` in force, unless the same subject already has one in force for that purpose,
    /// which is returned instead. An objection over an existing restriction upgrades its basis:
    /// it asks for more.
    async fn restrict(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewRestriction,
        at: OffsetDateTime,
    ) -> Result<RestrictionId, StoreError>;

    /// Schedules the lift of a restriction in force for `due`, recording why, and returns it.
    /// It stays in force until [`Self::lift_due`] runs at or after `due`, which leaves the host
    /// time to tell the subject first (Art. 18(3)). `None` when it does not exist, was already
    /// lifted, or already has a lift scheduled.
    async fn schedule_lift(
        &self,
        tx: &mut dyn StoreTx,
        id: RestrictionId,
        note: &str,
        due: OffsetDateTime,
    ) -> Result<Option<Restriction>, StoreError>;

    /// Lifts every restriction whose scheduled lift is due at `now`, and returns them.
    async fn lift_due(&self, now: OffsetDateTime) -> Result<Vec<Restriction>, StoreError>;

    /// Lifts a restriction in force at once, recording why. `None` when it does not exist or was
    /// already lifted. A host that must inform the subject first uses [`Self::schedule_lift`].
    async fn lift(
        &self,
        tx: &mut dyn StoreTx,
        id: RestrictionId,
        note: &str,
        at: OffsetDateTime,
    ) -> Result<Option<Restriction>, StoreError>;

    /// One restriction, in force or lifted.
    async fn get(&self, id: RestrictionId) -> Result<Option<Restriction>, StoreError>;

    /// The restrictions in force for `subject`.
    async fn active_for(&self, subject: &SubjectRef) -> Result<Vec<Restriction>, StoreError>;

    /// Every restriction `subject` has had, in force and lifted, newest first.
    async fn history_for(&self, subject: &SubjectRef) -> Result<Vec<Restriction>, StoreError>;

    /// Every subject of `tenant` with a restriction in force for `purpose`, for a batch job to
    /// exclude in one step. Processing sites that read their own tables should join the store's
    /// table instead, so the exclusion and the read are one statement.
    async fn restricted_subjects(
        &self,
        tenant: &TenantId,
        purpose: &Purpose,
    ) -> Result<Vec<SubjectRef>, StoreError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn purposes_are_dotted_lowercase_segments() {
        for good in ["recsys.profiling", "sync.anilist.push", "a", "x_y-z.0"] {
            assert!(Purpose::new(good).is_ok(), "{good:?}");
        }
        let long = "a".repeat(65);
        for bad in [
            "",
            ".x",
            "x.",
            "a..b",
            "Recsys",
            "a b",
            "a/b",
            long.as_str(),
        ] {
            assert!(Purpose::new(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn the_basis_round_trips_its_stored_spelling() {
        for basis in [RestrictionBasis::Restriction, RestrictionBasis::Objection] {
            assert_eq!(RestrictionBasis::parse(basis.as_str()), Some(basis));
        }
        assert_eq!(RestrictionBasis::parse("other"), None);
    }
}
