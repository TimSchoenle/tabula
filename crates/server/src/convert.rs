//! Between the task API's messages and the engine's types.

use std::time::Duration;

use tabula_core::{
    ErasePolicy, ExportPolicy, Namespace, Partition, Protocol, Restriction, RestrictionBasis,
    SectionInfo, SectionSpec, TaskPhase,
};
use tabula_proto::task::v1 as pb;
use time::OffsetDateTime;
use tonic::Status;

pub(crate) fn protocol(version: Option<&pb::ProtocolVersion>) -> Result<Protocol, Status> {
    let v = version.ok_or_else(|| Status::invalid_argument("protocol is required"))?;
    Ok(Protocol::new(v.major, v.minor))
}

pub(crate) const fn to_pb_protocol(protocol: Protocol) -> pb::ProtocolVersion {
    pb::ProtocolVersion {
        major: protocol.major,
        minor: protocol.minor,
    }
}

fn reason(reason: Option<&pb::Reason>) -> Result<String, Status> {
    reason
        .map(|r| r.reason.clone())
        .filter(|r| !r.trim().is_empty())
        .ok_or_else(|| Status::invalid_argument("a policy reason is required"))
}

fn export_policy(policy: Option<&pb::ExportPolicy>) -> Result<ExportPolicy, Status> {
    use pb::export_policy::Policy;
    match policy.and_then(|p| p.policy.as_ref()) {
        Some(Policy::Exported(_)) => Ok(ExportPolicy::Exported),
        Some(Policy::Excluded(r)) => Ok(ExportPolicy::Excluded {
            reason: reason(Some(r))?,
        }),
        Some(Policy::Derived(r)) => Ok(ExportPolicy::Derived {
            reason: reason(Some(r))?,
        }),
        None => Err(Status::invalid_argument("export_policy is required")),
    }
}

fn erase_policy(policy: Option<&pb::ErasePolicy>) -> Result<ErasePolicy, Status> {
    use pb::erase_policy::Policy;
    match policy.and_then(|p| p.policy.as_ref()) {
        Some(Policy::Cascade(_)) => Ok(ErasePolicy::Cascade),
        Some(Policy::Explicit(_)) => Ok(ErasePolicy::Explicit),
        Some(Policy::RetainedPseudonymised(r)) => Ok(ErasePolicy::RetainedPseudonymised {
            reason: reason(Some(r))?,
        }),
        Some(Policy::External(r)) => Ok(ErasePolicy::External {
            reason: reason(Some(r))?,
        }),
        Some(Policy::Processor(name)) if !name.trim().is_empty() => {
            Ok(ErasePolicy::Processor { name: name.clone() })
        }
        Some(Policy::Processor(_)) => Err(Status::invalid_argument("a processor needs a name")),
        None => Err(Status::invalid_argument("erase_policy is required")),
    }
}

pub(crate) fn duration(value: Option<&prost_types::Duration>) -> Result<Option<Duration>, Status> {
    value
        .map(|d| {
            let secs = u64::try_from(d.seconds)
                .map_err(|_| Status::invalid_argument("a duration must not be negative"))?;
            let nanos = u32::try_from(d.nanos)
                .ok()
                .filter(|n| *n < 1_000_000_000)
                .ok_or_else(|| {
                    Status::invalid_argument("a duration's nanos must be in 0..1000000000")
                })?;
            Ok(Duration::new(secs, nanos))
        })
        .transpose()
}

pub(crate) fn timestamp(at: OffsetDateTime) -> prost_types::Timestamp {
    prost_types::Timestamp {
        seconds: at.unix_timestamp(),
        nanos: i32::try_from(at.nanosecond()).unwrap_or(0),
    }
}

/// A registration's section, checked like a compiled-in section would be.
pub(crate) fn spec(section: Option<&pb::SectionRegistration>) -> Result<SectionSpec, Status> {
    let s = section.ok_or_else(|| Status::invalid_argument("section is required"))?;
    let info = s
        .info
        .as_ref()
        .ok_or_else(|| Status::invalid_argument("info is required"))?;
    let mut spec = SectionSpec::new(
        s.name.clone(),
        s.version,
        SectionInfo::new(
            info.purpose.clone(),
            info.legal_basis.clone(),
            info.retention.clone(),
            info.recipients.clone(),
        ),
        export_policy(s.export_policy.as_ref())?,
        erase_policy(s.erase_policy.as_ref())?,
    )
    .map_err(|e| Status::invalid_argument(e.to_string()))?;
    spec.erasable = s.erasable;
    spec.erase_after.clone_from(&s.erase_after);
    if spec.erase_after.iter().any(|a| a == &spec.name) {
        return Err(Status::invalid_argument(
            "a section cannot erase after itself",
        ));
    }
    spec.namespace = s
        .namespace
        .as_deref()
        .map(Namespace::new)
        .transpose()
        .map_err(|e| Status::invalid_argument(e.to_string()))?;
    if let Some(schema) = &s.row_schema {
        serde_json::from_str::<serde_json::Value>(schema)
            .map_err(|_| Status::invalid_argument("row_schema is not JSON"))?;
    }
    spec.row_schema.clone_from(&s.row_schema);
    spec.timeout = duration(s.timeout.as_ref())?;
    Ok(spec)
}

/// The API's phase for an engine phase a remote worker runs; `None` for the engine's own.
pub(crate) const fn phase(phase: TaskPhase) -> Option<pb::Phase> {
    match phase {
        TaskPhase::SectionPlan => Some(pb::Phase::Plan),
        TaskPhase::Extract => Some(pb::Phase::Extract),
        TaskPhase::Erase => Some(pb::Phase::Erase),
        TaskPhase::SectionVerify => Some(pb::Phase::Verify),
        _ => None,
    }
}

pub(crate) fn partition(partition: &Partition) -> pb::Partition {
    pb::Partition {
        bounds: partition.bounds.to_string(),
        cost: partition.cost,
    }
}

pub(crate) fn from_pb_partition(partition: &pb::Partition) -> Result<Partition, Status> {
    let bounds = serde_json::from_str(&partition.bounds)
        .map_err(|_| Status::invalid_argument("partition bounds are not JSON"))?;
    if partition.cost == 0 {
        return Err(Status::invalid_argument("a partition costs at least 1"));
    }
    Ok(Partition {
        bounds,
        cost: partition.cost,
    })
}

pub(crate) fn restriction(r: &Restriction) -> pb::Restriction {
    pb::Restriction {
        id: r.id.to_string(),
        tenant: r.subject.tenant().as_str().to_owned(),
        subject_id: r.subject.id().to_owned(),
        purpose: r.purpose.as_str().to_owned(),
        basis: match r.basis {
            RestrictionBasis::Restriction => pb::RestrictionBasis::Restriction,
            RestrictionBasis::Objection => pb::RestrictionBasis::Objection,
        }
        .into(),
        since: Some(timestamp(r.since)),
        lifted_at: r.lifted_at.map(timestamp),
    }
}

/// `message`, without any of `secrets` and at most `cap` bytes long, so subject data never
/// reaches a stored error. Every occurrence is replaced, even of a short secret: a mangled
/// message is better than a leaked id.
pub(crate) fn scrub<'a>(
    message: &str,
    secrets: impl IntoIterator<Item = &'a str>,
    cap: usize,
) -> String {
    let mut out = message.to_owned();
    for secret in secrets {
        if !secret.is_empty() {
            out = out.replace(secret, "<redacted>");
        }
    }
    if out.len() > cap {
        let mut end = cap;
        while !out.is_char_boundary(end) {
            end -= 1;
        }
        out.truncate(end);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_message_loses_identifiers_and_length() {
        let out = scrub(
            "no row for a@example.org (subject s-1) in s-1's shard",
            ["s-1", "a@example.org"],
            200,
        );
        assert_eq!(
            out,
            "no row for <redacted> (subject <redacted>) in <redacted>'s shard"
        );
        assert_eq!(scrub("ääää", [], 3), "ä");
    }

    #[test]
    fn a_negative_duration_is_refused() {
        let bad = prost_types::Duration {
            seconds: -1,
            nanos: 0,
        };
        assert!(duration(Some(&bad)).is_err());
        let ok = prost_types::Duration {
            seconds: 2,
            nanos: 500_000_000,
        };
        assert_eq!(
            duration(Some(&ok)).expect("valid"),
            Some(Duration::from_millis(2500))
        );
    }

    #[test]
    fn partitions_carry_json_bounds_and_a_cost() {
        let ok = pb::Partition {
            bounds: r#"{"from":1}"#.to_owned(),
            cost: 2,
        };
        assert_eq!(partition(&from_pb_partition(&ok).expect("valid")), ok);
        let free = pb::Partition {
            bounds: "{}".to_owned(),
            cost: 0,
        };
        assert!(from_pb_partition(&free).is_err());
        let text = pb::Partition {
            bounds: "nope".to_owned(),
            cost: 1,
        };
        assert!(from_pb_partition(&text).is_err());
    }
}
