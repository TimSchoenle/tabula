//! Processing restrictions (GDPR Art. 18) and objections (Art. 21): which purposes a subject's
//! data may no longer be used for, and the store that records them.
//!
//! The engine knows no purposes of its own. A host names them with [`Purpose`] and decides what
//! each one stops; the store only records which are in force for whom, so every processing site
//! can join against that record instead of asking per subject.
//!
//! A service that cannot join, because its data lives in another database, asks
//! [`RestrictionStore::is_restricted`], or keeps a local copy: a [`RestrictionFeed`] hands out
//! every restriction changed since a [`RestrictionCursor`], and
//! [`RestrictionCache`](crate::RestrictionCache) applies it.

use std::fmt;
use std::str::FromStr;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::id::{SubjectRef, TenantId};
use crate::store::{StoreError, StoreTx};

/// Longest accepted purpose, in bytes.
const MAX_PURPOSE: usize = 64;

/// Most subjects [`RestrictionStore::restricted_subjects`] returns in one page, and most
/// changes [`RestrictionFeed::restriction_changes`] returns in one call.
pub const MAX_RESTRICTION_PAGE: u32 = 10_000;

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

/// A restriction to record. `Debug` leaves out the host's request id.
///
/// Built with [`NewRestriction::new`]; set the other fields on the result.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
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

impl NewRestriction {
    /// A restriction of `subject`'s data for `purpose`, on `basis`, with no external reference.
    #[must_use]
    pub const fn new(subject: SubjectRef, purpose: Purpose, basis: RestrictionBasis) -> Self {
        Self {
            subject,
            purpose,
            basis,
            external_ref: None,
        }
    }
}

impl fmt::Debug for NewRestriction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewRestriction")
            .field("subject", &self.subject)
            .field("purpose", &self.purpose)
            .field("basis", &self.basis)
            .field(
                "external_ref",
                &self.external_ref.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// A recorded restriction, in force until `lifted_at`.
///
/// `Debug` leaves out the lift note and the host's request id, and the subject shows its tenant
/// only.
#[derive(Clone, PartialEq, Eq)]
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

impl fmt::Debug for Restriction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = |value: &Option<String>| value.as_ref().map(|_| "<redacted>");
        f.debug_struct("Restriction")
            .field("id", &self.id)
            .field("subject", &self.subject)
            .field("purpose", &self.purpose)
            .field("basis", &self.basis)
            .field("since", &self.since)
            .field("lifted_at", &self.lifted_at)
            .field("lift_due_at", &self.lift_due_at)
            .field("lift_note", &redacted(&self.lift_note))
            .field("external_ref", &redacted(&self.external_ref))
            .finish()
    }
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
    /// lifted, or already has a lift scheduled. `at` is when the lift was decided, which the
    /// audit trail records.
    async fn schedule_lift(
        &self,
        tx: &mut dyn StoreTx,
        id: RestrictionId,
        note: &str,
        due: OffsetDateTime,
        at: OffsetDateTime,
    ) -> Result<Option<Restriction>, StoreError>;

    /// Lifts up to `limit` restrictions whose scheduled lift is due at `now`, soonest due
    /// first, and returns them. Call it again while it returns `limit`. Fewer than `limit`
    /// ends this pass, not every due lift: a restriction another transaction holds is skipped
    /// and is lifted by a later pass, so call it on a schedule.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for a `limit` of 0 or above [`MAX_RESTRICTION_PAGE`].
    async fn lift_due(
        &self,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<Restriction>, StoreError>;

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

    /// Whether `subject` has a restriction in force for `purpose`. One indexed lookup, for a
    /// service that checks one subject at a time and cannot join the store's table.
    async fn is_restricted(
        &self,
        subject: &SubjectRef,
        purpose: &Purpose,
    ) -> Result<bool, StoreError>;

    /// Every restriction `subject` has had, in force and lifted, newest first.
    async fn history_for(&self, subject: &SubjectRef) -> Result<Vec<Restriction>, StoreError>;

    /// The subjects of `tenant` with a restriction in force for `purpose`, ordered by id: up to
    /// `limit` (at most [`MAX_RESTRICTION_PAGE`]) after the id `after`, for a batch job to
    /// exclude page by page. A page shorter than `limit` is the last. Processing sites that
    /// read their own tables should join the store's table instead, so the exclusion and the
    /// read are one statement.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for a `limit` of 0 or above [`MAX_RESTRICTION_PAGE`].
    async fn restricted_subjects(
        &self,
        tenant: &TenantId,
        purpose: &Purpose,
        after: Option<&str>,
        limit: u32,
    ) -> Result<Vec<SubjectRef>, StoreError>;
}

/// Error returned for a restriction cursor that does not parse.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid restriction cursor: two numbers joined by `.`")]
pub struct InvalidRestrictionCursor;

/// A position in a [`RestrictionFeed`]: the changes after it are the ones not yet seen. Written
/// as two numbers joined by `.`, so a consumer can keep it as text; only compare cursors from
/// the same store.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RestrictionCursor {
    major: i64,
    minor: i64,
}

impl RestrictionCursor {
    /// A cursor from a store's two position numbers.
    #[must_use]
    pub const fn new(major: i64, minor: i64) -> Self {
        Self { major, minor }
    }

    /// The store's two position numbers.
    #[must_use]
    pub const fn parts(self) -> (i64, i64) {
        (self.major, self.minor)
    }
}

impl fmt::Display for RestrictionCursor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

impl FromStr for RestrictionCursor {
    type Err = InvalidRestrictionCursor;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        let (major, minor) = value.split_once('.').ok_or(InvalidRestrictionCursor)?;
        let number = |s: &str| {
            if s.is_empty() || !s.bytes().all(|b| b.is_ascii_digit() || b == b'-') {
                return Err(InvalidRestrictionCursor);
            }
            s.parse::<i64>().map_err(|_| InvalidRestrictionCursor)
        };
        Ok(Self::new(number(major)?, number(minor)?))
    }
}

impl TryFrom<String> for RestrictionCursor {
    type Error = InvalidRestrictionCursor;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        value.parse()
    }
}

impl From<RestrictionCursor> for String {
    fn from(value: RestrictionCursor) -> Self {
        value.to_string()
    }
}

/// A restriction as it stands after a change, at its position in the feed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RestrictionChange {
    /// Where the change sits; pass the last one seen as `after` to read on.
    pub cursor: RestrictionCursor,
    /// The restriction as the change left it.
    pub restriction: Restriction,
}

/// One read of a [`RestrictionFeed`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RestrictionPage {
    /// The changes, in order.
    pub changes: Vec<RestrictionChange>,
    /// Whether a change committed before this read sorts after `changes` but is held back,
    /// because a transaction that began before it is still running. A short page that holds
    /// changes back has not reached the end of the feed: read on later.
    pub held_back: bool,
}

/// Every restriction change, in commit order, for a service that keeps a local copy.
///
/// The feed holds the latest state of each restriction: one changed twice between two reads is
/// returned once, as it stands, at the position of its last change. A change committed after a
/// read never lands behind the cursor that read returned, so a consumer that applies every page
/// in order holds exactly the restrictions in force as of its last read that was short and held
/// nothing back.
///
/// # Errors
/// [`StoreError::Backend`] when storage fails, [`StoreError::Corrupt`] for a stored value that
/// does not parse or a `limit` of 0 or above [`MAX_RESTRICTION_PAGE`].
#[async_trait]
pub trait RestrictionFeed: Send + Sync {
    /// Up to `limit` restrictions changed after `after` (from the start when `None`), of
    /// `tenant` only when one is given, in order. Empty when there is nothing newer.
    async fn restriction_changes(
        &self,
        tenant: Option<&TenantId>,
        after: Option<RestrictionCursor>,
        limit: u32,
    ) -> Result<RestrictionPage, StoreError>;
}

/// Checks a page size against [`MAX_RESTRICTION_PAGE`], for stores.
///
/// # Errors
/// [`StoreError::Corrupt`] for 0 or a size above the maximum.
pub fn check_restriction_page(limit: u32) -> Result<u32, StoreError> {
    if limit == 0 || limit > MAX_RESTRICTION_PAGE {
        return Err(StoreError::Corrupt(format!(
            "a restriction page holds 1 to {MAX_RESTRICTION_PAGE} entries, not {limit}"
        )));
    }
    Ok(limit)
}

#[cfg(test)]
mod tests {
    #[test]
    fn debug_leaves_out_subject_ids_and_notes() {
        let restriction = Restriction {
            id: RestrictionId::new(),
            subject: SubjectRef::new("subject-42").expect("valid subject"),
            purpose: Purpose::new("ads").expect("valid purpose"),
            basis: RestrictionBasis::Restriction,
            since: OffsetDateTime::UNIX_EPOCH,
            lifted_at: Some(OffsetDateTime::UNIX_EPOCH),
            lift_due_at: None,
            lift_note: Some("note-text".to_owned()),
            external_ref: Some("ref-77".to_owned()),
        };
        let change = RestrictionChange {
            cursor: RestrictionCursor::new(1, 2),
            restriction,
        };
        let shown = format!("{change:?}");
        for hidden in ["subject-42", "note-text", "ref-77"] {
            assert!(!shown.contains(hidden), "a redacted field shows: {shown}");
        }
        assert!(shown.contains("ads"), "the purpose stays: {shown}");
    }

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
    fn cursors_round_trip_as_text() {
        for cursor in [
            RestrictionCursor::new(0, 0),
            RestrictionCursor::new(812_345, 17),
            RestrictionCursor::new(-1, i64::MAX),
        ] {
            assert_eq!(cursor.to_string().parse(), Ok(cursor));
        }
        for bad in ["", "1", "1.", ".1", "a.1", "1.2.3", "1 .2", "+1.2"] {
            assert!(bad.parse::<RestrictionCursor>().is_err(), "{bad:?}");
        }
        assert!(RestrictionCursor::new(1, 9) < RestrictionCursor::new(2, 0));
    }

    #[test]
    fn page_sizes_are_bounded() {
        assert!(check_restriction_page(0).is_err());
        assert!(check_restriction_page(MAX_RESTRICTION_PAGE + 1).is_err());
        assert_eq!(check_restriction_page(1), Ok(1));
    }

    #[test]
    fn the_basis_round_trips_its_stored_spelling() {
        for basis in [RestrictionBasis::Restriction, RestrictionBasis::Objection] {
            assert_eq!(RestrictionBasis::parse(basis.as_str()), Some(basis));
        }
        assert_eq!(RestrictionBasis::parse("other"), None);
    }
}
