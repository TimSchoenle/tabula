//! Between the engine's section types and the task API's messages.

use std::time::Duration;

use secrecy::SecretString;
use tabula_core::{
    ErasePolicy, ExportPolicy, JobId, Partition, Section, SectionEraser, SectionError,
    SectionErrorKind, SubjectRef, TenantId,
};
use tabula_proto::task::v1 as pb;
use time::OffsetDateTime;

/// Why a registration could not be described in the protocol.
#[derive(Debug, thiserror::Error)]
#[error("section {section}: {reason}")]
#[non_exhaustive]
pub struct Unrepresentable {
    /// The section.
    pub section: String,
    /// What the protocol cannot carry.
    pub reason: String,
}

fn reason(text: &str) -> pb::Reason {
    pb::Reason {
        reason: text.to_owned(),
    }
}

fn export_policy(
    section: &str,
    policy: &ExportPolicy,
) -> Result<pb::ExportPolicy, Unrepresentable> {
    use pb::export_policy::Policy;
    let policy = match policy {
        ExportPolicy::Exported => Policy::Exported(pb::Exported {}),
        ExportPolicy::Excluded { reason: r } => Policy::Excluded(reason(r)),
        ExportPolicy::Derived { reason: r } => Policy::Derived(reason(r)),
        other => {
            return Err(Unrepresentable {
                section: section.to_owned(),
                reason: format!("export policy {other:?} has no protocol form"),
            });
        }
    };
    Ok(pb::ExportPolicy {
        policy: Some(policy),
    })
}

fn erase_policy(section: &str, policy: &ErasePolicy) -> Result<pb::ErasePolicy, Unrepresentable> {
    use pb::erase_policy::Policy;
    let policy = match policy {
        ErasePolicy::Cascade => Policy::Cascade(pb::Cascade {}),
        ErasePolicy::Explicit => Policy::Explicit(pb::Explicit {}),
        ErasePolicy::RetainedPseudonymised { reason: r } => {
            Policy::RetainedPseudonymised(reason(r))
        }
        ErasePolicy::External { reason: r } => Policy::External(reason(r)),
        ErasePolicy::Processor { name } => Policy::Processor(name.clone()),
        other => {
            return Err(Unrepresentable {
                section: section.to_owned(),
                reason: format!("erase policy {other:?} has no protocol form"),
            });
        }
    };
    Ok(pb::ErasePolicy {
        policy: Some(policy),
    })
}

pub(crate) fn duration(value: Duration) -> prost_types::Duration {
    prost_types::Duration {
        seconds: i64::try_from(value.as_secs()).unwrap_or(i64::MAX),
        nanos: i32::try_from(value.subsec_nanos()).unwrap_or(0),
    }
}

pub(crate) fn timestamp(at: Option<&prost_types::Timestamp>) -> Option<OffsetDateTime> {
    let at = at?;
    let nanos = i128::from(at.seconds) * 1_000_000_000 + i128::from(at.nanos);
    OffsetDateTime::from_unix_timestamp_nanos(nanos).ok()
}

/// The registration of `section` at `version`, with its eraser when it has one.
pub(crate) fn registration(
    section: &dyn Section,
    eraser: Option<&dyn SectionEraser>,
    version: u32,
    row_schema: Option<&str>,
) -> Result<pb::SectionRegistration, Unrepresentable> {
    let name = section.name();
    let info = section.describe();
    Ok(pb::SectionRegistration {
        name: name.to_owned(),
        version,
        info: Some(pb::SectionInfo {
            purpose: info.purpose,
            legal_basis: info.legal_basis,
            retention: info.retention,
            recipients: info.recipients,
        }),
        export_policy: Some(export_policy(name, &section.export_policy())?),
        erase_policy: Some(erase_policy(name, &section.erase_policy())?),
        erasable: eraser.is_some(),
        erase_after: eraser.map_or_else(Vec::new, |e| {
            e.after().iter().map(|&a| a.to_owned()).collect()
        }),
        namespace: section.namespace().map(|n| n.as_str().to_owned()),
        row_schema: row_schema.map(str::to_owned),
        timeout: section.timeout().map(duration),
    })
}

/// A claimed task's context, read out of the message once.
pub(crate) struct TaskContext {
    pub(crate) subject: SubjectRef,
    /// Personal data: exposed only to build a section's context.
    pub(crate) identifier: Option<SecretString>,
    pub(crate) job: JobId,
    pub(crate) as_of: OffsetDateTime,
    pub(crate) attempt: u32,
    pub(crate) partition: Partition,
}

/// The context of `task`; a message that does not parse is the server's fault, and the task
/// fails as permanent.
pub(crate) fn context(task: &pb::Task) -> Result<TaskContext, SectionError> {
    let bad = |what: &str| SectionError::permanent(format!("the server sent a task with {what}"));
    let tenant = TenantId::new(task.tenant.clone()).map_err(|_| bad("an invalid tenant"))?;
    let subject = SubjectRef::in_tenant(tenant, task.subject_id.clone())
        .map_err(|_| bad("an invalid subject"))?;
    let job = uuid::Uuid::parse_str(&task.job_id)
        .map(JobId::from_uuid)
        .map_err(|_| bad("an invalid job id"))?;
    let as_of = timestamp(task.as_of.as_ref()).ok_or_else(|| bad("no as_of"))?;
    let partition = match &task.partition {
        Some(p) => Partition {
            bounds: serde_json::from_str(&p.bounds)
                .map_err(|_| bad("partition bounds that are not JSON"))?,
            cost: p.cost.max(1),
        },
        None => Partition {
            bounds: serde_json::json!({}),
            cost: 1,
        },
    };
    Ok(TaskContext {
        subject,
        identifier: task.identifier.clone().map(SecretString::from),
        job,
        as_of,
        attempt: task.attempt.max(1),
        partition,
    })
}

pub(crate) fn pb_partition(partition: &Partition) -> pb::Partition {
    pb::Partition {
        bounds: partition.bounds.to_string(),
        cost: partition.cost.max(1),
    }
}

/// The `Fail` message for `error`.
pub(crate) fn failure(task: &pb::Task, error: &SectionError) -> pb::FailRequest {
    let kind = match error.kind {
        SectionErrorKind::Transient => pb::FailureKind::Transient,
        SectionErrorKind::Permanent => pb::FailureKind::Permanent,
        SectionErrorKind::NotReady => pb::FailureKind::NotReady,
    };
    pb::FailRequest {
        task_id: task.task_id.clone(),
        lease_token: task.lease_token.clone(),
        kind: kind.into(),
        retry_after: error.retry_after.map(duration),
        message: error.message.clone(),
    }
}

/// A failed call as a section failure: refused input is permanent, the rest may pass on retry.
#[expect(
    clippy::needless_pass_by_value,
    reason = "used as a `map_err` callback"
)]
pub(crate) fn status_error(status: tonic::Status) -> SectionError {
    let message = format!("tabula-server: {}: {}", status.code(), status.message());
    match status.code() {
        tonic::Code::InvalidArgument | tonic::Code::FailedPrecondition => {
            SectionError::permanent(message)
        }
        _ => SectionError::transient(message),
    }
}

#[cfg(test)]
mod tests {
    use secrecy::ExposeSecret;

    use super::*;

    #[test]
    fn a_task_reads_into_a_context() {
        let job = JobId::new();
        let task = pb::Task {
            job_id: job.as_uuid().to_string(),
            tenant: "acme".to_owned(),
            subject_id: "s-1".to_owned(),
            identifier: Some("a@example.org".to_owned()),
            as_of: Some(prost_types::Timestamp {
                seconds: 1_700_000_000,
                nanos: 5,
            }),
            attempt: 2,
            partition: Some(pb::Partition {
                bounds: r#"{"from":3}"#.to_owned(),
                cost: 7,
            }),
            ..pb::Task::default()
        };
        let cx = context(&task).expect("valid");
        assert_eq!(cx.job, job);
        assert_eq!(cx.subject.tenant().as_str(), "acme");
        assert_eq!(cx.subject.id(), "s-1");
        assert_eq!(
            cx.identifier.as_ref().map(ExposeSecret::expose_secret),
            Some("a@example.org")
        );
        assert_eq!(cx.as_of.unix_timestamp(), 1_700_000_000);
        assert_eq!(cx.attempt, 2);
        assert_eq!(cx.partition.bounds["from"], 3);
        assert_eq!(
            pb_partition(&cx.partition),
            task.partition.clone().expect("set")
        );

        let broken = pb::Task {
            job_id: "nope".to_owned(),
            ..task
        };
        assert_eq!(
            context(&broken).err().map(|e| e.kind),
            Some(SectionErrorKind::Permanent)
        );
    }

    #[test]
    fn refused_input_fails_for_good() {
        let refused = status_error(tonic::Status::invalid_argument("row 3"));
        assert_eq!(refused.kind, SectionErrorKind::Permanent);
        let down = status_error(tonic::Status::unavailable("down"));
        assert_eq!(down.kind, SectionErrorKind::Transient);
    }
}
