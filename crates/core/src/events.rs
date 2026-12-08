//! Job and restriction events for hosts and other services: the audit trail read as an outbox.
//!
//! The store's audit trail ([`AuditStore`](crate::AuditStore)) is written in the transaction of
//! every change, so it doubles as a transactional outbox: an event is delivered only once the
//! change it reports has committed, and a change that rolls back sends nothing. An
//! [`EventOutbox`] keeps one cursor per consumer ([`EndpointId`]), such as a webhook endpoint,
//! and a list of deliveries to retry, so one failing event does not hold back the ones after it.

use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::audit::{AuditAction, AuditEvent};
use crate::model::{JobKind, JobStatus};
use crate::store::StoreError;

/// The events a consumer can subscribe to, each derived from an audit event.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub enum EventKind {
    /// A job was created (`job.created`).
    #[serde(rename = "job.created")]
    JobCreated,
    /// An export's volumes are ready to download (`job.ready`).
    #[serde(rename = "job.ready")]
    JobReady,
    /// A job failed (`job.failed`).
    #[serde(rename = "job.failed")]
    JobFailed,
    /// An erasure finished: the subject's data is gone (`erasure.completed`).
    #[serde(rename = "erasure.completed")]
    ErasureCompleted,
    /// A processing restriction was put in force, upgraded, scheduled to lift or lifted
    /// (`restriction.changed`). The event names the restriction, never the subject: a consumer
    /// that keeps a copy reads the subject from the store's
    /// [`RestrictionFeed`](crate::RestrictionFeed).
    #[serde(rename = "restriction.changed")]
    RestrictionChanged,
    /// A rectification of a subject's data was recorded (`rectification.recorded`). The event
    /// names the rectification and its sections, never the subject.
    #[serde(rename = "rectification.recorded")]
    RectificationRecorded,
    /// A recipient is owed a notice of a rectification, erasure or restriction
    /// (`notice.required`), Art. 19 GDPR. The event names the notice, the recipient and the
    /// cause; the host settles the notice once it has told the recipient.
    #[serde(rename = "notice.required")]
    NoticeRequired,
}

impl EventKind {
    /// Every kind, in a fixed order.
    pub const ALL: [Self; 7] = [
        Self::JobCreated,
        Self::JobReady,
        Self::JobFailed,
        Self::ErasureCompleted,
        Self::RestrictionChanged,
        Self::RectificationRecorded,
        Self::NoticeRequired,
    ];

    /// The event's name, such as `job.ready`.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::JobCreated => "job.created",
            Self::JobReady => "job.ready",
            Self::JobFailed => "job.failed",
            Self::ErasureCompleted => "erasure.completed",
            Self::RestrictionChanged => "restriction.changed",
            Self::RectificationRecorded => "rectification.recorded",
            Self::NoticeRequired => "notice.required",
        }
    }

    /// The kind an audit event is published as, if any. A status change recorded before stores
    /// kept the job's kind (migration 0025) is not published.
    #[must_use]
    pub fn of(action: &AuditAction) -> Option<Self> {
        match action {
            AuditAction::JobCreated { .. } => Some(Self::JobCreated),
            AuditAction::JobStatus { kind, to, .. } => match (kind, to) {
                (_, JobStatus::Failed) => Some(Self::JobFailed),
                (Some(JobKind::Export), JobStatus::Succeeded) => Some(Self::JobReady),
                (Some(JobKind::Erase), JobStatus::Succeeded) => Some(Self::ErasureCompleted),
                _ => None,
            },
            AuditAction::RestrictionCreated { .. }
            | AuditAction::RestrictionUpgraded { .. }
            | AuditAction::RestrictionLiftScheduled { .. }
            | AuditAction::RestrictionLifted { .. } => Some(Self::RestrictionChanged),
            AuditAction::RectificationRecorded { .. } => Some(Self::RectificationRecorded),
            AuditAction::NoticeRequired { .. } => Some(Self::NoticeRequired),
            _ => None,
        }
    }
}

/// Names a consumer of the outbox, which keeps its own cursor: 1 to 64 of `[a-z0-9_-]`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct EndpointId(String);

/// Error returned for an endpoint id outside `[a-z0-9_-]{1,64}`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("endpoint id {0:?} must be 1 to 64 of [a-z0-9_-]")]
pub struct InvalidEndpointId(String);

impl EndpointId {
    /// Checks and wraps an endpoint id.
    ///
    /// # Errors
    /// [`InvalidEndpointId`] for an empty id, one over 64 bytes, or one with another character.
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidEndpointId> {
        let id = id.into();
        let valid = (1..=64).contains(&id.len())
            && id
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
        if valid {
            Ok(Self(id))
        } else {
            Err(InvalidEndpointId(id))
        }
    }

    /// The id.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for EndpointId {
    type Error = InvalidEndpointId;

    fn try_from(id: String) -> Result<Self, Self::Error> {
        Self::new(id)
    }
}

impl From<EndpointId> for String {
    fn from(id: EndpointId) -> Self {
        id.0
    }
}

impl std::fmt::Display for EndpointId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// Where an event sits in the outbox.
///
/// Opaque to consumers: the store orders events by it, and a cursor moves past one by it. The
/// Postgres store orders by the writing transaction, then by `seq`, so an event committed late
/// is never skipped.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct OutboxPosition {
    /// The store's ordering of the writing transaction; 0 where the store has none.
    pub txn: u64,
    /// The event's [`AuditEvent::seq`].
    pub seq: u64,
}

/// An audit event as the outbox hands it out.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct OutboxEvent {
    /// Its place in the outbox.
    pub position: OutboxPosition,
    /// The event.
    pub event: AuditEvent,
}

/// A delivery to try again.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Retry {
    /// The event.
    pub event: AuditEvent,
    /// Attempts made so far.
    pub attempts: u32,
}

/// The outbox of job events, one cursor per consumer.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when storage fails.
#[async_trait]
pub trait EventOutbox: Send + Sync {
    /// Takes `endpoint`'s cursor, or `None` while another process holds it. A consumer seen
    /// for the first time is sent what happens from then on, not the history, and never misses
    /// an event; it may also get events committed just before it was first seen, while an
    /// older transaction was still running. What the cursor records takes effect at
    /// [`EndpointCursor::commit`]; a dropped cursor is released once its transaction ends.
    async fn lock_endpoint(
        &self,
        endpoint: &EndpointId,
    ) -> Result<Option<Box<dyn EndpointCursor>>, StoreError>;

    /// Waits until an event may have been recorded, or `timeout` passes. Wakes early only as a
    /// hint; a consumer polls after the timeout either way.
    async fn wait_for_events(&self, timeout: Duration);
}

/// One consumer's place in the outbox, held exclusively until committed or dropped. A dropped
/// cursor records nothing, except in stores without transactions, which say so.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when storage fails, and [`StoreError::Corrupt`]
/// for a stored event that does not parse.
#[async_trait]
pub trait EndpointCursor: Send {
    /// Up to `limit` events after the cursor, in order. Only events no running transaction can
    /// still precede are handed out, so an event committed after a later one is not skipped.
    async fn next(&mut self, limit: u32) -> Result<Vec<OutboxEvent>, StoreError>;

    /// Moves the cursor past `position`.
    async fn advance(&mut self, position: OutboxPosition) -> Result<(), StoreError>;

    /// Records a failed delivery of the event `seq` after `attempts` attempts, with `error`
    /// (which must hold no subject data). `retry_at` is when to try again; `None` gives up,
    /// keeping the record for an operator.
    async fn defer(
        &mut self,
        seq: u64,
        attempts: u32,
        retry_at: Option<OffsetDateTime>,
        error: &str,
    ) -> Result<(), StoreError>;

    /// Up to `limit` deferred deliveries due at `now`, soonest first. One whose event was
    /// swept from the trail is dropped.
    async fn due(&mut self, now: OffsetDateTime, limit: u32) -> Result<Vec<Retry>, StoreError>;

    /// Records that the deferred delivery of `seq` succeeded.
    async fn delivered(&mut self, seq: u64) -> Result<(), StoreError>;

    /// Records everything above and releases the cursor.
    async fn commit(self: Box<Self>) -> Result<(), StoreError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn audit_events_publish_as_their_kind() {
        let status = |kind, to| AuditAction::JobStatus {
            kind,
            from: JobStatus::Running,
            to,
            error: None,
        };
        let cases = [
            (
                status(Some(JobKind::Export), JobStatus::Succeeded),
                Some(EventKind::JobReady),
            ),
            (
                status(Some(JobKind::Erase), JobStatus::Succeeded),
                Some(EventKind::ErasureCompleted),
            ),
            (status(None, JobStatus::Failed), Some(EventKind::JobFailed)),
            (status(None, JobStatus::Succeeded), None),
            (status(Some(JobKind::Export), JobStatus::Cancelled), None),
            (
                AuditAction::SectionVerified {
                    section: "s".to_owned(),
                },
                None,
            ),
            (
                AuditAction::RestrictionLifted {
                    restriction: crate::RestrictionId::new(),
                    purpose: crate::Purpose::new("ads").expect("valid purpose"),
                },
                Some(EventKind::RestrictionChanged),
            ),
            (
                AuditAction::NoticeRequired {
                    notice: crate::NoticeId::new(),
                    recipient: crate::RecipientId::new("crm").expect("valid recipient"),
                    cause: crate::NoticeCause::Erasure(crate::JobId::new()),
                },
                Some(EventKind::NoticeRequired),
            ),
            (
                AuditAction::NoticeSettled {
                    notice: crate::NoticeId::new(),
                    recipient: crate::RecipientId::new("crm").expect("valid recipient"),
                    outcome: crate::NoticeOutcome::Notified,
                },
                None,
            ),
        ];
        for (action, kind) in cases {
            assert_eq!(EventKind::of(&action), kind, "{action:?}");
        }
        for kind in EventKind::ALL {
            let json = serde_json::to_value(kind).expect("serializes");
            assert_eq!(json, kind.as_str());
        }
    }

    #[test]
    fn endpoint_ids_are_plain_names() {
        assert!(EndpointId::new("crm-sync_1").is_ok());
        for bad in ["", "Upper", "a.b", &"x".repeat(65)] {
            assert!(EndpointId::new(bad).is_err(), "{bad:?}");
        }
    }
}
