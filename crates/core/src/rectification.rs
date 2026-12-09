//! Rectification (Art. 16 GDPR) and recipient notification (Art. 19 GDPR).
//!
//! The host corrects the subject's data itself, usually with one update in its own system, and
//! records the correction here as a [`Rectification`]. For each rectification, erasure or
//! restriction it then asks for a [`Notice`] to every recipient it disclosed the data to; the
//! store keeps each notice open until the host settles it as sent, impossible or needing
//! disproportionate effort, the exceptions Art. 19 allows. Rectifications and new notices are
//! published as events, so a recipient can be told by webhook.
//!
//! Notices name their recipient and their cause, never the subject. A rectification names its
//! subject until the subject is erased: [`JobStore::forget_subject`](crate::JobStore) deletes it.

use std::collections::BTreeSet;
use std::fmt;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::id::{JobId, SubjectRef, TenantId};
use crate::restriction::RestrictionId;
use crate::store::{StoreError, StoreTx};

/// Longest rectification note or settle note stored, in bytes.
pub const MAX_NOTE_TEXT: usize = 2000;

/// Most notices one [`RectificationStore::pending_notices`] call returns.
pub const MAX_NOTICE_PAGE: u32 = 1000;

macro_rules! uuid_id {
    ($(#[$doc:meta])* $name:ident) => {
        $(#[$doc])*
        #[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(Uuid);

        impl $name {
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

        impl Default for $name {
            fn default() -> Self {
                Self::new()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }
    };
}

uuid_id!(
    /// Identifier of one rectification.
    RectificationId
);
uuid_id!(
    /// Identifier of one notice to a recipient.
    NoticeId
);

/// Names a recipient the host disclosed data to, such as a processor or a partner: 1 to 64 of
/// `[a-z0-9_-]`. The host keeps what the name stands for.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct RecipientId(String);

/// Error returned for a recipient id outside `[a-z0-9_-]{1,64}`. It does not carry the
/// rejected text, which may be personal data (an email address given by mistake).
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a recipient id must be 1 to 64 of [a-z0-9_-]")]
pub struct InvalidRecipientId;

impl RecipientId {
    /// Checks and wraps a recipient id.
    ///
    /// # Errors
    /// [`InvalidRecipientId`] for an empty id, one over 64 bytes, or one with another character.
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidRecipientId> {
        let id = id.into();
        let valid = (1..=64).contains(&id.len())
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
        if valid {
            Ok(Self(id))
        } else {
            Err(InvalidRecipientId)
        }
    }

    /// The id.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for RecipientId {
    type Error = InvalidRecipientId;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        Self::new(id)
    }
}

impl From<RecipientId> for String {
    fn from(id: RecipientId) -> Self {
        id.0
    }
}

impl fmt::Display for RecipientId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// A correction to record.
///
/// `Debug` leaves out the note and the host's reference, and the subject shows its tenant only.
///
/// Built with [`NewRectification::new`]; set the other fields on the result.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct NewRectification {
    /// Whose data was corrected.
    pub subject: SubjectRef,
    /// The sections whose data was corrected, by name: at least one.
    pub sections: BTreeSet<String>,
    /// What was corrected, in words: 1 to [`MAX_NOTE_TEXT`] bytes. Describe the correction, not
    /// the data: the note stays until the subject is erased.
    pub note: String,
    /// The host's request id, opaque to the engine: at most 256 bytes.
    pub external_ref: Option<String>,
}

impl NewRectification {
    /// A correction of `sections` of `subject`'s data, described by `note`, with no external
    /// reference.
    #[must_use]
    pub fn new(subject: SubjectRef, sections: BTreeSet<String>, note: impl Into<String>) -> Self {
        Self {
            subject,
            sections,
            note: note.into(),
            external_ref: None,
        }
    }

    /// Checks the rectification before a store records it.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for no sections, an empty section name, an empty or overlong
    /// note, or an external reference over 256 bytes.
    pub fn check(&self) -> Result<(), StoreError> {
        if self.sections.is_empty() || self.sections.iter().any(String::is_empty) {
            return Err(StoreError::Corrupt(
                "a rectification names at least one section, by a non-empty name".into(),
            ));
        }
        checked_note_text(&self.note, "a rectification note")?;
        if self.external_ref.as_ref().is_some_and(|r| r.len() > 256) {
            return Err(StoreError::Corrupt(
                "a rectification's external reference is at most 256 bytes".into(),
            ));
        }
        Ok(())
    }
}

impl fmt::Debug for NewRectification {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NewRectification")
            .field("subject", &self.subject)
            .field("sections", &self.sections)
            .field("note", &"<redacted>")
            .field(
                "external_ref",
                &self.external_ref.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// A recorded correction.
///
/// `Debug` leaves out the note and the host's reference, and the subject shows its tenant only.
#[derive(Clone, PartialEq, Eq)]
pub struct Rectification {
    /// Its id.
    pub id: RectificationId,
    /// Whose data was corrected.
    pub subject: SubjectRef,
    /// The sections whose data was corrected.
    pub sections: BTreeSet<String>,
    /// What was corrected.
    pub note: String,
    /// The host's request id.
    pub external_ref: Option<String>,
    /// When it was recorded.
    pub recorded_at: OffsetDateTime,
}

impl fmt::Debug for Rectification {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Rectification")
            .field("id", &self.id)
            .field("subject", &self.subject)
            .field("sections", &self.sections)
            .field("note", &"<redacted>")
            .field(
                "external_ref",
                &self.external_ref.as_ref().map(|_| "<redacted>"),
            )
            .field("recorded_at", &self.recorded_at)
            .finish()
    }
}

/// What a recipient must be told about.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum NoticeCause {
    /// A recorded rectification.
    Rectification(RectificationId),
    /// An erasure job.
    Erasure(JobId),
    /// A processing restriction.
    Restriction(RestrictionId),
}

impl NoticeCause {
    /// The stored spelling of the cause's kind.
    #[must_use]
    pub const fn kind(self) -> &'static str {
        match self {
            Self::Rectification(_) => "rectification",
            Self::Erasure(_) => "erasure",
            Self::Restriction(_) => "restriction",
        }
    }

    /// The cause's id.
    #[must_use]
    pub const fn id(self) -> Uuid {
        match self {
            Self::Rectification(id) => id.as_uuid(),
            Self::Erasure(id) => id.as_uuid(),
            Self::Restriction(id) => id.as_uuid(),
        }
    }

    /// The cause from its stored kind and id.
    #[must_use]
    pub fn parse(kind: &str, id: Uuid) -> Option<Self> {
        match kind {
            "rectification" => Some(Self::Rectification(RectificationId::from_uuid(id))),
            "erasure" => Some(Self::Erasure(JobId::from_uuid(id))),
            "restriction" => Some(Self::Restriction(RestrictionId::from_uuid(id))),
            _ => None,
        }
    }
}

/// How a notice was settled.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum NoticeOutcome {
    /// The recipient was told.
    Notified,
    /// Telling the recipient proved impossible, say because it no longer exists.
    Impossible,
    /// Telling the recipient would involve disproportionate effort.
    DisproportionateEffort,
}

impl NoticeOutcome {
    /// The stored spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Notified => "notified",
            Self::Impossible => "impossible",
            Self::DisproportionateEffort => "disproportionate_effort",
        }
    }

    /// Parses the stored spelling.
    #[must_use]
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "notified" => Some(Self::Notified),
            "impossible" => Some(Self::Impossible),
            "disproportionate_effort" => Some(Self::DisproportionateEffort),
            _ => None,
        }
    }
}

/// A recipient that must be told of a rectification, erasure or restriction.
///
/// `Debug` leaves out the settle note.
#[derive(Clone, PartialEq, Eq)]
pub struct Notice {
    /// Its id.
    pub id: NoticeId,
    /// The tenant of its cause.
    pub tenant: TenantId,
    /// Whom to tell.
    pub recipient: RecipientId,
    /// What about.
    pub cause: NoticeCause,
    /// When it was asked for.
    pub required_at: OffsetDateTime,
    /// When and how it was settled, `None` while open.
    pub settled: Option<(OffsetDateTime, NoticeOutcome)>,
    /// Why it was not sent, for an outcome other than [`NoticeOutcome::Notified`], or how, if
    /// the host recorded it.
    pub settle_note: Option<String>,
}

impl fmt::Debug for Notice {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Notice")
            .field("id", &self.id)
            .field("tenant", &self.tenant)
            .field("recipient", &self.recipient)
            .field("cause", &self.cause)
            .field("required_at", &self.required_at)
            .field("settled", &self.settled)
            .field(
                "settle_note",
                &self.settle_note.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// The trimmed text, or an error for an empty or overlong one.
///
/// # Errors
/// [`StoreError::Corrupt`] naming `what` when the trimmed text is empty or longer than
/// [`MAX_NOTE_TEXT`] bytes.
pub fn checked_note_text<'a>(text: &'a str, what: &str) -> Result<&'a str, StoreError> {
    let text = text.trim();
    if text.is_empty() || text.len() > MAX_NOTE_TEXT {
        return Err(StoreError::Corrupt(format!(
            "{what} is 1 to {MAX_NOTE_TEXT} bytes"
        )));
    }
    Ok(text)
}

/// The trimmed settle note for `outcome`, or an error when the outcome needs one and it is
/// missing, or the note is empty or overlong.
///
/// # Errors
/// [`StoreError::Corrupt`] as described.
pub fn checked_settle_note(
    outcome: NoticeOutcome,
    note: Option<&str>,
) -> Result<Option<&str>, StoreError> {
    match (outcome, note) {
        (NoticeOutcome::Notified, None) => Ok(None),
        (_, Some(note)) => checked_note_text(note, "a settle note").map(Some),
        (_, None) => Err(StoreError::Corrupt(
            "a notice not sent records why, in a settle note".into(),
        )),
    }
}

/// Checks a page size for [`RectificationStore::pending_notices`].
///
/// # Errors
/// [`StoreError::Corrupt`] for 0 or more than [`MAX_NOTICE_PAGE`].
pub fn check_notice_page(limit: u32) -> Result<u32, StoreError> {
    if limit == 0 || limit > MAX_NOTICE_PAGE {
        return Err(StoreError::Corrupt(format!(
            "a notice page holds 1 to {MAX_NOTICE_PAGE}"
        )));
    }
    Ok(limit)
}

/// Records rectifications and the notices recipients are owed (Art. 16 and 19 GDPR).
///
/// Writes take a [`StoreTx`] from [`RectificationStore::begin_notices`], so a host can commit them
/// with its own correction, or not at all. Every write is audited.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when storage fails, and [`StoreError::Corrupt`]
/// for a stored value that does not parse or a transaction this store did not open.
#[async_trait]
pub trait RectificationStore: Send + Sync {
    /// Opens a transaction for rectifications, notices and the host's own writes.
    async fn begin_notices(&self) -> Result<Box<dyn StoreTx>, StoreError>;

    /// Commits a transaction from [`Self::begin_notices`].
    async fn commit_notices(&self, tx: Box<dyn StoreTx>) -> Result<(), StoreError>;

    /// Records `new` at `at` and returns its id.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when [`NewRectification::check`] refuses `new`.
    async fn record_rectification(
        &self,
        tx: &mut dyn StoreTx,
        new: &NewRectification,
        at: OffsetDateTime,
    ) -> Result<RectificationId, StoreError>;

    /// One rectification, unless it was deleted with its subject.
    async fn rectification(&self, id: RectificationId)
    -> Result<Option<Rectification>, StoreError>;

    /// Every rectification of `subject`, oldest first, as the subject may ask to see.
    async fn rectifications_for(
        &self,
        subject: &SubjectRef,
    ) -> Result<Vec<Rectification>, StoreError>;

    /// Asks for a notice to each of `recipients` about `cause`, at `at`, and returns their ids
    /// in the order given. A recipient already owed a notice about `cause` keeps it: its id is
    /// returned and nothing is added. The notice takes the tenant of `cause`.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for a cause the store does not hold (a deleted rectification
    /// included) and for a recipient named twice.
    async fn require_notices(
        &self,
        tx: &mut dyn StoreTx,
        cause: NoticeCause,
        recipients: &[RecipientId],
        at: OffsetDateTime,
    ) -> Result<Vec<NoticeId>, StoreError>;

    /// Settles an open notice at `at` and returns it. `None` when it does not exist or was
    /// already settled.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] when [`checked_settle_note`] refuses the note.
    async fn settle_notice(
        &self,
        tx: &mut dyn StoreTx,
        id: NoticeId,
        outcome: NoticeOutcome,
        note: Option<&str>,
        at: OffsetDateTime,
    ) -> Result<Option<Notice>, StoreError>;

    /// Every notice about `cause`, in the order they were asked for.
    async fn notices_for(&self, cause: NoticeCause) -> Result<Vec<Notice>, StoreError>;

    /// Up to `limit` (at most [`MAX_NOTICE_PAGE`]) open notices of `tenant` after the notice
    /// `after`, oldest first. A page shorter than `limit` is the last.
    ///
    /// # Errors
    /// [`StoreError::Corrupt`] for a `limit` of 0 or above [`MAX_NOTICE_PAGE`].
    async fn pending_notices(
        &self,
        tenant: &TenantId,
        after: Option<NoticeId>,
        limit: u32,
    ) -> Result<Vec<Notice>, StoreError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recipient_ids_are_plain_names() {
        assert!(RecipientId::new("crm_partner-1").is_ok());
        for bad in ["", "Upper", "a.b", &"x".repeat(65)] {
            assert!(RecipientId::new(bad).is_err(), "{bad:?}");
        }
        let err = RecipientId::new("alice@example.com").expect_err("refused");
        assert!(
            !format!("{err} {err:?}").contains("alice"),
            "the rejected text stays out of the error"
        );
    }

    #[test]
    fn rectifications_are_checked_and_redacted() {
        let mut new = {
            let mut v = NewRectification::new(
                SubjectRef::new("user-1").expect("subject"),
                BTreeSet::from(["profile".to_owned()]),
                "corrected the postal address",
            );
            v.external_ref = Some("ticket-9".into());
            v
        };
        assert!(new.check().is_ok());
        let shown = format!("{new:?}");
        for secret in ["postal", "ticket-9", "user-1"] {
            assert!(!shown.contains(secret), "{shown}");
        }
        new.sections.clear();
        assert!(new.check().is_err());
        new.sections.insert(String::new());
        assert!(new.check().is_err());
        new.sections = BTreeSet::from(["profile".to_owned()]);
        new.note = " ".into();
        assert!(new.check().is_err());
        new.note = "x".into();
        new.external_ref = Some("r".repeat(257));
        assert!(new.check().is_err());
    }

    #[test]
    fn a_settle_note_is_needed_unless_notified() {
        assert_eq!(checked_settle_note(NoticeOutcome::Notified, None), Ok(None));
        assert_eq!(
            checked_settle_note(NoticeOutcome::Notified, Some(" by mail ")),
            Ok(Some("by mail"))
        );
        assert!(checked_settle_note(NoticeOutcome::Impossible, None).is_err());
        assert!(checked_settle_note(NoticeOutcome::DisproportionateEffort, Some(" ")).is_err());
    }

    #[test]
    fn causes_and_outcomes_round_trip_their_stored_spelling() {
        let causes = [
            NoticeCause::Rectification(RectificationId::new()),
            NoticeCause::Erasure(JobId::new()),
            NoticeCause::Restriction(RestrictionId::new()),
        ];
        for cause in causes {
            assert_eq!(NoticeCause::parse(cause.kind(), cause.id()), Some(cause));
            let json = serde_json::to_value(cause).expect("serializes");
            assert_eq!(json["kind"], cause.kind());
        }
        assert_eq!(NoticeCause::parse("other", Uuid::nil()), None);
        for outcome in [
            NoticeOutcome::Notified,
            NoticeOutcome::Impossible,
            NoticeOutcome::DisproportionateEffort,
        ] {
            assert_eq!(NoticeOutcome::parse(outcome.as_str()), Some(outcome));
            assert_eq!(
                serde_json::to_value(outcome).expect("serializes"),
                outcome.as_str()
            );
        }
    }

    #[test]
    fn notice_pages_are_bounded() {
        assert!(check_notice_page(0).is_err());
        assert_eq!(check_notice_page(MAX_NOTICE_PAGE), Ok(MAX_NOTICE_PAGE));
        assert!(check_notice_page(MAX_NOTICE_PAGE + 1).is_err());
    }
}
