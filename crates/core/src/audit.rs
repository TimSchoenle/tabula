//! The audit trail: what the engine did for each request, kept after the request's data is gone.
//!
//! A store appends an [`AuditEvent`] in the same transaction as every change it records: a job
//! created or changing status, a part recorded, a section erased or verified, a task failing for
//! good, a deadline extended, a volume written, downloaded or purged, and each processing
//! restriction put in force, upgraded to an objection, scheduled to lift or lifted. Events name
//! sections, purposes, counts, times and ids; they hold no subject identifier and no row data, so
//! the trail can be
//! kept for as long as the host needs evidence, independent of the data it describes. Error
//! texts come from [`SectionError`](crate::SectionError) messages, which must not hold subject
//! data either.

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::artifact::PurgeReason;
use crate::id::{ArtifactId, JobId, TenantId};
use crate::legal_hold::{HoldBasis, HoldId};
use crate::model::{JobKind, JobStatus, TaskPhase};
use crate::placement::Region;
use crate::rectification::{NoticeCause, NoticeId, NoticeOutcome, RecipientId, RectificationId};
use crate::restriction::{Purpose, RestrictionBasis, RestrictionId};
use crate::store::StoreError;

/// One entry of the audit trail: of a job, or of a processing restriction.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditEvent {
    /// Position in the store's trail, from 1, rising with every event. Within one job, events
    /// recorded by one change share their time, and `seq` orders them.
    pub seq: u64,
    /// The job the event belongs to; `None` for the event of a restriction, a legal hold, a
    /// rectification or a notice not about an erasure, which names what it is about in its
    /// detail.
    pub job: Option<JobId>,
    /// The tenant of the job, or of what the event is about.
    pub tenant: TenantId,
    /// When the change happened, by the clock the store was given.
    #[serde(with = "time::serde::rfc3339")]
    pub at: OffsetDateTime,
    /// What happened.
    #[serde(flatten)]
    pub action: AuditAction,
}

/// What an [`AuditEvent`] records. Serialized as `{"action": "<name>", "detail": {...}}`, the
/// names being [`AuditAction::name`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "action", content = "detail")]
#[non_exhaustive]
pub enum AuditAction {
    /// The job was created.
    #[serde(rename = "job.created")]
    JobCreated {
        /// Export or erasure.
        kind: JobKind,
        /// When the subject must have an answer, if the job has a deadline.
        #[serde(with = "time::serde::rfc3339::option")]
        deadline: Option<OffsetDateTime>,
        /// The region the job's blobs are kept in.
        region: Option<Region>,
    },
    /// The job's status changed.
    #[serde(rename = "job.status")]
    JobStatus {
        /// Export or erasure; `None` for an event recorded before stores kept it (migration
        /// 0025).
        #[serde(default)]
        kind: Option<JobKind>,
        /// The status before.
        from: JobStatus,
        /// The status after.
        to: JobStatus,
        /// The job's error, when it failed.
        error: Option<String>,
    },
    /// The job's deadline was extended.
    #[serde(rename = "job.deadline_extended")]
    DeadlineExtended {
        /// The new deadline.
        #[serde(with = "time::serde::rfc3339")]
        deadline: OffsetDateTime,
        /// The deadline before the extension.
        #[serde(with = "time::serde::rfc3339")]
        original: OffsetDateTime,
        /// The reason told to the subject.
        reason: String,
    },
    /// An extract task recorded a part of an export.
    #[serde(rename = "part.recorded")]
    PartRecorded {
        /// The section the part holds rows of.
        section: String,
        /// The part's position within the section, from 0.
        seq: u32,
        /// Rows in the part.
        rows: u64,
        /// Size of the part in bytes.
        bytes: u64,
    },
    /// An erase task finished: the section removed one partition of the subject's data.
    #[serde(rename = "section.erased")]
    SectionErased {
        /// The section.
        section: String,
        /// The partition's position within the section, from 0.
        seq: u32,
    },
    /// A section's verify task found none of the subject's data left.
    #[serde(rename = "section.verified")]
    SectionVerified {
        /// The section.
        section: String,
    },
    /// A task failed for good.
    #[serde(rename = "task.failed")]
    TaskFailed {
        /// The task's phase.
        phase: TaskPhase,
        /// The section it ran, if any.
        section: Option<String>,
        /// The task's last error.
        error: Option<String>,
    },
    /// A volume of an export was written.
    #[serde(rename = "artifact.created")]
    ArtifactCreated {
        /// The volume's artifact.
        artifact: ArtifactId,
        /// The volume's number, from 1.
        volume: u32,
        /// Size of the volume in bytes.
        bytes: u64,
        /// When the volume stops being offered.
        #[serde(with = "time::serde::rfc3339")]
        expires_at: OffsetDateTime,
    },
    /// A volume was downloaded.
    #[serde(rename = "artifact.downloaded")]
    ArtifactDownloaded {
        /// The volume's artifact.
        artifact: ArtifactId,
        /// The volume's number, from 1.
        volume: u32,
        /// Downloads counted so far, this one included.
        downloads: u32,
    },
    /// A volume was purged: its key is gone, so it can no longer be read.
    #[serde(rename = "artifact.purged")]
    ArtifactPurged {
        /// The volume's artifact.
        artifact: ArtifactId,
        /// The volume's number, from 1.
        volume: u32,
        /// Why it was purged.
        reason: PurgeReason,
    },
    /// A processing restriction was put in force.
    #[serde(rename = "restriction.created")]
    RestrictionCreated {
        /// The restriction.
        restriction: RestrictionId,
        /// What the subject's data may no longer be used for.
        purpose: Purpose,
        /// The right it rests on.
        basis: RestrictionBasis,
    },
    /// An objection was raised over a restriction in force, which now rests on it; a lift that
    /// was scheduled is withdrawn.
    #[serde(rename = "restriction.upgraded")]
    RestrictionUpgraded {
        /// The restriction.
        restriction: RestrictionId,
        /// Its purpose.
        purpose: Purpose,
        /// The right it now rests on.
        basis: RestrictionBasis,
    },
    /// A lift of a restriction was scheduled; it stays in force until then.
    #[serde(rename = "restriction.lift_scheduled")]
    RestrictionLiftScheduled {
        /// The restriction.
        restriction: RestrictionId,
        /// Its purpose.
        purpose: Purpose,
        /// When the lift takes effect.
        #[serde(with = "time::serde::rfc3339")]
        due: OffsetDateTime,
    },
    /// A restriction was lifted: the purpose applies to the subject's data again.
    #[serde(rename = "restriction.lifted")]
    RestrictionLifted {
        /// The restriction.
        restriction: RestrictionId,
        /// Its purpose.
        purpose: Purpose,
    },
    /// An erasure left a section in place for a legal hold.
    #[serde(rename = "section.exempted")]
    SectionExempted {
        /// The section.
        section: String,
        /// The hold that keeps it.
        hold: HoldId,
        /// The hold's ground.
        basis: HoldBasis,
    },
    /// A legal hold was placed.
    #[serde(rename = "hold.placed")]
    HoldPlaced {
        /// The hold.
        hold: HoldId,
        /// Its ground.
        basis: HoldBasis,
        /// The sections it keeps; `None` for all.
        sections: Option<Vec<String>>,
        /// When it ends by itself, if it has a fixed end.
        #[serde(with = "time::serde::rfc3339::option")]
        until: Option<OffsetDateTime>,
    },
    /// A legal hold was released.
    #[serde(rename = "hold.released")]
    HoldReleased {
        /// The hold.
        hold: HoldId,
    },
    /// A rectification of the subject's data was recorded.
    #[serde(rename = "rectification.recorded")]
    RectificationRecorded {
        /// The rectification.
        rectification: RectificationId,
        /// The sections whose data was corrected.
        sections: Vec<String>,
    },
    /// A recipient is owed a notice.
    #[serde(rename = "notice.required")]
    NoticeRequired {
        /// The notice.
        notice: NoticeId,
        /// Whom to tell.
        recipient: RecipientId,
        /// What about.
        cause: NoticeCause,
    },
    /// A notice was settled.
    #[serde(rename = "notice.settled")]
    NoticeSettled {
        /// The notice.
        notice: NoticeId,
        /// Whom it was for.
        recipient: RecipientId,
        /// How it was settled.
        outcome: NoticeOutcome,
    },
}

impl AuditAction {
    /// The action's stored name, such as `job.created`.
    #[must_use]
    pub const fn name(&self) -> &'static str {
        match self {
            Self::JobCreated { .. } => "job.created",
            Self::JobStatus { .. } => "job.status",
            Self::DeadlineExtended { .. } => "job.deadline_extended",
            Self::PartRecorded { .. } => "part.recorded",
            Self::SectionErased { .. } => "section.erased",
            Self::SectionVerified { .. } => "section.verified",
            Self::TaskFailed { .. } => "task.failed",
            Self::ArtifactCreated { .. } => "artifact.created",
            Self::ArtifactDownloaded { .. } => "artifact.downloaded",
            Self::ArtifactPurged { .. } => "artifact.purged",
            Self::RestrictionCreated { .. } => "restriction.created",
            Self::RestrictionUpgraded { .. } => "restriction.upgraded",
            Self::RestrictionLiftScheduled { .. } => "restriction.lift_scheduled",
            Self::RestrictionLifted { .. } => "restriction.lifted",
            Self::SectionExempted { .. } => "section.exempted",
            Self::HoldPlaced { .. } => "hold.placed",
            Self::HoldReleased { .. } => "hold.released",
            Self::RectificationRecorded { .. } => "rectification.recorded",
            Self::NoticeRequired { .. } => "notice.required",
            Self::NoticeSettled { .. } => "notice.settled",
        }
    }

    /// The restriction the event is about, for a restriction's event.
    #[must_use]
    pub const fn restriction(&self) -> Option<RestrictionId> {
        match self {
            Self::RestrictionCreated { restriction, .. }
            | Self::RestrictionUpgraded { restriction, .. }
            | Self::RestrictionLiftScheduled { restriction, .. }
            | Self::RestrictionLifted { restriction, .. } => Some(*restriction),
            _ => None,
        }
    }

    /// The legal hold the event is about, for a hold's event.
    #[must_use]
    pub const fn hold(&self) -> Option<HoldId> {
        match self {
            Self::HoldPlaced { hold, .. } | Self::HoldReleased { hold } => Some(*hold),
            _ => None,
        }
    }
}

/// Reads and prunes the audit trail. The store writes it itself, with each change it records.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when storage fails, and [`StoreError::Corrupt`]
/// for a stored event that does not parse.
#[async_trait]
pub trait AuditStore: Send + Sync {
    /// Every event of `job`, in order. Empty for a job the store does not know, or whose trail
    /// was swept.
    async fn job_audit(&self, job: JobId) -> Result<Vec<AuditEvent>, StoreError>;

    /// Every event of a processing restriction, in order: put in force, upgraded, lift scheduled,
    /// lifted. Empty for a restriction the store does not know, or whose trail was swept.
    async fn restriction_audit(
        &self,
        restriction: RestrictionId,
    ) -> Result<Vec<AuditEvent>, StoreError>;

    /// Deletes every event recorded before `cutoff` and returns how many. The trail outlives the
    /// data it describes, so the host chooses how long to keep it: as long as it may have to
    /// show what it did for a request.
    async fn sweep_audit(&self, cutoff: OffsetDateTime) -> Result<u64, StoreError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_event_serializes_its_action_by_name() {
        let event = AuditEvent {
            seq: 7,
            job: Some(JobId::from_uuid(uuid::Uuid::from_u128(1))),
            tenant: TenantId::default(),
            at: OffsetDateTime::UNIX_EPOCH,
            action: AuditAction::PartRecorded {
                section: "orders".to_owned(),
                seq: 0,
                rows: 3,
                bytes: 120,
            },
        };
        let json = serde_json::to_value(&event).expect("serializes");
        assert_eq!(json["action"], "part.recorded");
        assert_eq!(json["detail"]["rows"], 3);
        assert_eq!(json["at"], "1970-01-01T00:00:00Z");
        let back: AuditEvent = serde_json::from_value(json).expect("reads back");
        assert_eq!(back, event);
        assert_eq!(event.action.name(), "part.recorded");
    }

    #[test]
    fn every_name_matches_its_serialized_tag() {
        let artifact = ArtifactId::new();
        let restriction = RestrictionId::new();
        let purpose = Purpose::new("recsys.profiling").expect("valid purpose");
        let actions = [
            AuditAction::JobCreated {
                kind: JobKind::Export,
                deadline: None,
                region: None,
            },
            AuditAction::JobStatus {
                kind: Some(JobKind::Export),
                from: JobStatus::Queued,
                to: JobStatus::Running,
                error: None,
            },
            AuditAction::DeadlineExtended {
                deadline: OffsetDateTime::UNIX_EPOCH,
                original: OffsetDateTime::UNIX_EPOCH,
                reason: "r".to_owned(),
            },
            AuditAction::PartRecorded {
                section: "s".to_owned(),
                seq: 0,
                rows: 0,
                bytes: 0,
            },
            AuditAction::SectionErased {
                section: "s".to_owned(),
                seq: 0,
            },
            AuditAction::SectionVerified {
                section: "s".to_owned(),
            },
            AuditAction::TaskFailed {
                phase: TaskPhase::Extract,
                section: None,
                error: None,
            },
            AuditAction::ArtifactCreated {
                artifact,
                volume: 1,
                bytes: 0,
                expires_at: OffsetDateTime::UNIX_EPOCH,
            },
            AuditAction::ArtifactDownloaded {
                artifact,
                volume: 1,
                downloads: 1,
            },
            AuditAction::ArtifactPurged {
                artifact,
                volume: 1,
                reason: PurgeReason::Expired,
            },
            AuditAction::RestrictionCreated {
                restriction,
                purpose: purpose.clone(),
                basis: RestrictionBasis::Restriction,
            },
            AuditAction::RestrictionUpgraded {
                restriction,
                purpose: purpose.clone(),
                basis: RestrictionBasis::Objection,
            },
            AuditAction::RestrictionLiftScheduled {
                restriction,
                purpose: purpose.clone(),
                due: OffsetDateTime::UNIX_EPOCH,
            },
            AuditAction::RestrictionLifted {
                restriction,
                purpose,
            },
        ];
        for action in actions {
            let json = serde_json::to_value(&action).expect("serializes");
            assert_eq!(json["action"], action.name());
            assert_eq!(
                action.restriction().is_some(),
                action.name().starts_with("restriction."),
            );
        }
    }
}
