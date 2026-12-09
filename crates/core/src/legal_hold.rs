//! Legal holds: the exemptions from erasure that Art. 17(3) GDPR allows.
//!
//! A hold keeps some or all of a subject's data through an erasure, for a stated reason, until it
//! is released or its end date passes. An erasure planned while a hold covers every section
//! fails at once and erases nothing; one planned while a hold covers some sections erases the
//! rest and records which sections it left, and why, as the job's [`Exemption`]s.
//!
//! The engine does not decide whether a hold is lawful: the host records the controller's
//! decision. Holds outlive the erasures they answer, so their subject stays on record until the
//! host releases them and sweeps them by its own retention rules.

use std::collections::BTreeSet;
use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::id::{JobId, LeaseId, SubjectRef, TaskId};
use crate::store::{StoreError, StoreTx};

/// Longest hold reason or release note stored, in bytes.
pub const MAX_HOLD_TEXT: usize = 2000;

/// Identifier of one legal hold.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HoldId(Uuid);

impl HoldId {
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

impl Default for HoldId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for HoldId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// The ground of Art. 17(3) GDPR a hold rests on.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HoldBasis {
    /// (a): exercising the right of freedom of expression and information.
    FreedomOfExpression,
    /// (b): a legal obligation, or a task carried out in the public interest or in the exercise
    /// of official authority, such as a statutory retention period.
    LegalObligation,
    /// (c): public interest in the area of public health.
    PublicHealth,
    /// (d): archiving in the public interest, scientific or historical research, or statistics.
    Archiving,
    /// (e): the establishment, exercise or defence of legal claims.
    LegalClaims,
}

impl HoldBasis {
    /// The stored spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::FreedomOfExpression => "freedom_of_expression",
            Self::LegalObligation => "legal_obligation",
            Self::PublicHealth => "public_health",
            Self::Archiving => "archiving",
            Self::LegalClaims => "legal_claims",
        }
    }

    /// Parses the stored spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "freedom_of_expression" => Some(Self::FreedomOfExpression),
            "legal_obligation" => Some(Self::LegalObligation),
            "public_health" => Some(Self::PublicHealth),
            "archiving" => Some(Self::Archiving),
            "legal_claims" => Some(Self::LegalClaims),
            _ => None,
        }
    }
}

impl fmt::Display for HoldBasis {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// A hold to place.
///
/// `Debug` leaves out the reason and the host's reference, and the subject shows its tenant only.
///
/// Built with [`NewHold::new`]; set the other fields on the result.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NewHold {
    /// Whose data.
    pub subject: SubjectRef,
    /// The sections it keeps, by name; `None` keeps every section.
    pub sections: Option<BTreeSet<String>>,
    /// The ground it rests on.
    pub basis: HoldBasis,
    /// Why, in the controller's words: 1 to [`MAX_HOLD_TEXT`] bytes.
    pub reason: String,
    /// When it ends by itself, if it has a fixed end, such as the end of a retention period.
    pub until: Option<OffsetDateTime>,
    /// The host's reference, such as a case number, opaque to the engine.
    pub external_ref: Option<String>,
}

impl NewHold {
    /// A hold on every section of `subject`'s data, on `basis`, for `reason`, with no end and
    /// no external reference.
    #[must_use]
    pub fn new(subject: SubjectRef, basis: HoldBasis, reason: impl Into<String>) -> Self {
        Self {
            subject,
            sections: None,
            basis,
            reason: reason.into(),
            until: None,
            external_ref: None,
        }
    }

    /// Checks the hold before a store records it, placed at `at`.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for an empty or overlong reason, an empty section set or an empty
    /// section name, an external reference over 256 bytes, or an end at or before `at`.
    pub fn check(&self, at: OffsetDateTime) -> Result<(), StoreError> {
        checked_hold_text(&self.reason, "a hold reason")?;
        if let Some(sections) = &self.sections
            && (sections.is_empty() || sections.iter().any(String::is_empty))
        {
            return Err(StoreError::Corrupt(
                "a hold names at least one section, by a non-empty name; `None` holds them all"
                    .into(),
            ));
        }
        if self.external_ref.as_ref().is_some_and(|r| r.len() > 256) {
            return Err(StoreError::Corrupt(
                "a hold's external reference is at most 256 bytes".into(),
            ));
        }
        if self.until.is_some_and(|until| until <= at) {
            return Err(StoreError::Corrupt("a hold ends after it is placed".into()));
        }
        Ok(())
    }
}

impl fmt::Debug for NewHold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewHold")
            .field("subject", &self.subject)
            .field("sections", &self.sections)
            .field("basis", &self.basis)
            .field("reason", &"<redacted>")
            .field("until", &self.until)
            .field(
                "external_ref",
                &self.external_ref.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// A recorded hold.
///
/// `Debug` leaves out the reason, the release note and the host's reference, and the subject
/// shows its tenant only.
#[derive(Clone, PartialEq, Eq)]
pub struct LegalHold {
    /// Its id.
    pub id: HoldId,
    /// Whose data.
    pub subject: SubjectRef,
    /// The sections it keeps; `None` keeps every section.
    pub sections: Option<BTreeSet<String>>,
    /// The ground it rests on.
    pub basis: HoldBasis,
    /// Why.
    pub reason: String,
    /// When it ends by itself, if it has a fixed end.
    pub until: Option<OffsetDateTime>,
    /// The host's reference.
    pub external_ref: Option<String>,
    /// When it was placed.
    pub placed_at: OffsetDateTime,
    /// When it was released, `None` until then.
    pub released_at: Option<OffsetDateTime>,
    /// Why it was released.
    pub release_note: Option<String>,
}

impl LegalHold {
    /// Whether it keeps data at `at`: not released, and not past its end.
    #[must_use]
    pub fn is_active(&self, at: OffsetDateTime) -> bool {
        self.released_at.is_none() && self.until.is_none_or(|until| until > at)
    }

    /// Whether it keeps `section`.
    #[must_use]
    pub fn covers(&self, section: &str) -> bool {
        self.sections
            .as_ref()
            .is_none_or(|sections| sections.contains(section))
    }

    /// Whether it keeps every section.
    #[must_use]
    pub const fn covers_all(&self) -> bool {
        self.sections.is_none()
    }
}

impl fmt::Debug for LegalHold {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let redacted = |value: &Option<String>| value.as_ref().map(|_| "<redacted>");
        f.debug_struct("LegalHold")
            .field("id", &self.id)
            .field("subject", &self.subject)
            .field("sections", &self.sections)
            .field("basis", &self.basis)
            .field("reason", &"<redacted>")
            .field("until", &self.until)
            .field("external_ref", &redacted(&self.external_ref))
            .field("placed_at", &self.placed_at)
            .field("released_at", &self.released_at)
            .field("release_note", &redacted(&self.release_note))
            .finish()
    }
}

/// A section an erasure left in place, and the hold it left it for.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Exemption {
    /// The section.
    pub section: String,
    /// The hold that keeps it. A section the engine left because it must be erased after a held
    /// one names that section's hold.
    pub hold: HoldId,
    /// The hold's ground, as it was when the erasure was planned.
    pub basis: HoldBasis,
}

/// The trimmed text, or an error for an empty or overlong one.
///
/// # Errors
/// [`StoreError::Corrupt`] naming `what` when the trimmed text is empty or longer than
/// [`MAX_HOLD_TEXT`] bytes.
pub fn checked_hold_text<'a>(text: &'a str, what: &str) -> Result<&'a str, StoreError> {
    let text = text.trim();
    if text.is_empty() || text.len() > MAX_HOLD_TEXT {
        return Err(StoreError::Corrupt(format!(
            "{what} is 1 to {MAX_HOLD_TEXT} bytes"
        )));
    }
    Ok(text)
}

/// Records legal holds and the exemptions erasures made for them.
///
/// Placing and releasing take a [`StoreTx`] from [`LegalHoldStore::begin_holds`], so a host can
/// commit them with its own record of the decision, or not at all. Both are audited.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when storage fails, and [`StoreError::Corrupt`]
/// for a stored value that does not parse or a transaction this store did not open.
#[async_trait]
pub trait LegalHoldStore: Send + Sync {
    /// Opens a transaction for holds and the host's own writes.
    async fn begin_holds(&self) -> Result<Box<dyn StoreTx>, StoreError>;

    /// Commits a transaction from [`Self::begin_holds`].
    async fn commit_holds(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError>;

    /// Places `new` at `at` and returns its id. An erasure planned from then on keeps what it
    /// covers; one already planned is not changed.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when [`NewHold::check`] refuses `new`.
    async fn place_hold(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewHold,
        at: OffsetDateTime,
    ) -> Result<HoldId, StoreError>;

    /// Releases a hold at `at`, recording why, and returns it. `None` when it does not exist or
    /// was already released. A hold past its end needs no release, but may still be given one.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for an empty or overlong note.
    async fn release_hold(
        &self,
        tx: &mut dyn StoreTx,
        id: HoldId,
        note: &str,
        at: OffsetDateTime,
    ) -> Result<Option<LegalHold>, StoreError>;

    /// One hold, active or not.
    async fn hold(&self, id: HoldId) -> Result<Option<LegalHold>, StoreError>;

    /// The holds that keep data of `subject` at `at`, oldest first.
    async fn active_holds(
        &self,
        subject: &SubjectRef,
        at: OffsetDateTime,
    ) -> Result<Vec<LegalHold>, StoreError>;

    /// Records the sections the erasure planned by `task` leaves in place, replacing what an
    /// earlier attempt at its plan recorded. Each is audited at `at`.
    ///
    /// Fenced by the lease: returns `false`, recording nothing, unless `lease` still owns
    /// `task`, so an attempt that lost its lease cannot overwrite the exemptions of the one that
    /// took over.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for an exemption that names no section or an unknown hold, or a
    /// section exempted twice.
    async fn record_exemptions(
        &self,
        task: TaskId,
        lease: LeaseId,
        exemptions: &[Exemption],
        at: OffsetDateTime,
    ) -> Result<bool, StoreError>;

    /// The sections erasure `job` left in place, by section name. Empty for a job that left none
    /// or that the store does not know.
    async fn exemptions(&self, job: JobId) -> Result<Vec<Exemption>, StoreError>;
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    fn hold(sections: Option<&[&str]>) -> LegalHold {
        LegalHold {
            id: HoldId::new(),
            subject: SubjectRef::new("user-1").expect("subject"),
            sections: sections.map(|s| s.iter().map(|&n| n.to_owned()).collect()),
            basis: HoldBasis::LegalObligation,
            reason: "invoices are kept ten years".into(),
            until: Some(datetime!(2030-01-01 0:00 UTC)),
            external_ref: Some("case-7".into()),
            placed_at: datetime!(2026-01-01 0:00 UTC),
            released_at: None,
            release_note: None,
        }
    }

    #[test]
    fn a_hold_is_active_until_released_or_past_its_end() {
        let mut held = hold(None);
        assert!(held.is_active(datetime!(2029-12-31 23:59 UTC)));
        assert!(!held.is_active(datetime!(2030-01-01 0:00 UTC)));
        held.released_at = Some(datetime!(2027-01-01 0:00 UTC));
        assert!(!held.is_active(datetime!(2026-06-01 0:00 UTC)));
    }

    #[test]
    fn a_hold_covers_its_sections_or_all() {
        assert!(hold(None).covers("orders"));
        assert!(hold(None).covers_all());
        let some = hold(Some(&["invoices"]));
        assert!(some.covers("invoices"));
        assert!(!some.covers("orders"));
        assert!(!some.covers_all());
    }

    #[test]
    fn debug_leaves_out_reason_reference_and_subject_id() {
        let held = hold(None);
        let shown = format!("{held:?}");
        assert!(!shown.contains("ten years"), "{shown}");
        assert!(!shown.contains("case-7"), "{shown}");
        assert!(!shown.contains("user-1"), "{shown}");
    }

    #[test]
    fn new_holds_are_checked() {
        let at = datetime!(2026-01-01 0:00 UTC);
        let mut new = NewHold::new(
            SubjectRef::new("user-1").expect("subject"),
            HoldBasis::LegalClaims,
            "pending lawsuit",
        );
        assert!(new.check(at).is_ok());
        assert!(!format!("{new:?}").contains("lawsuit"));
        new.until = Some(at);
        assert!(new.check(at).is_err());
        new.until = None;
        new.sections = Some(BTreeSet::new());
        assert!(new.check(at).is_err());
        new.sections = Some(BTreeSet::from([String::new()]));
        assert!(new.check(at).is_err());
        new.sections = None;
        new.reason = "  ".into();
        assert!(new.check(at).is_err());
        new.reason = "x".repeat(MAX_HOLD_TEXT + 1);
        assert!(new.check(at).is_err());
    }

    #[test]
    fn the_basis_round_trips_its_stored_spelling() {
        for basis in [
            HoldBasis::FreedomOfExpression,
            HoldBasis::LegalObligation,
            HoldBasis::PublicHealth,
            HoldBasis::Archiving,
            HoldBasis::LegalClaims,
        ] {
            assert_eq!(HoldBasis::parse(basis.as_str()), Some(basis));
            assert_eq!(
                serde_json::to_value(basis).expect("serialize"),
                serde_json::Value::String(basis.as_str().into())
            );
        }
        assert_eq!(HoldBasis::parse("other"), None);
    }
}
