//! `Debug` for the messages that carry personal data or a credential. The derived one would print
//! a subject's identifiers, exported rows, partition bounds and lease tokens into logs and
//! traces, so these print everything else and mark those fields as redacted. The wire format is
//! untouched.

use core::fmt;

use crate::task::v1::{AppendRowsRequest, Partition, Restriction, Task};

const REDACTED: &str = "<redacted>";

impl fmt::Debug for Task {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Task")
            .field("task_id", &self.task_id)
            .field("lease_token", &REDACTED)
            .field("lease_expires_at", &self.lease_expires_at)
            .field("phase", &self.phase())
            .field("job_id", &self.job_id)
            .field("job_kind", &self.job_kind())
            .field("section", &self.section)
            .field("partition", &self.partition)
            .field("seq", &self.seq)
            .field("attempt", &self.attempt)
            .field("as_of", &self.as_of)
            .field("tenant", &self.tenant)
            .field("subject_id", &REDACTED)
            .field("identifier", &self.identifier.as_ref().map(|_| REDACTED))
            .finish()
    }
}

impl fmt::Debug for AppendRowsRequest {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AppendRowsRequest")
            .field("task_id", &self.task_id)
            .field("lease_token", &REDACTED)
            .field("seq", &self.seq)
            .field("rows", &format_args!("<{} redacted>", self.rows.len()))
            .finish()
    }
}

/// Bounds can hold key values of the subject's rows.
impl fmt::Debug for Partition {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Partition")
            .field("bounds", &REDACTED)
            .field("cost", &self.cost)
            .finish()
    }
}

impl fmt::Debug for Restriction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Restriction")
            .field("id", &self.id)
            .field("tenant", &self.tenant)
            .field("subject_id", &REDACTED)
            .field("purpose", &self.purpose)
            .field("basis", &self.basis())
            .field("since", &self.since)
            .field("lifted_at", &self.lifted_at)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn task_debug_hides_identifiers_and_token() {
        let task = Task {
            task_id: "t-1".to_owned(),
            lease_token: "secret-token".to_owned(),
            subject_id: "alice@example.com".to_owned(),
            identifier: Some("alice-handle".to_owned()),
            section: "orders".to_owned(),
            partition: Some(Partition {
                bounds: r#"{"from":"bob@example.com"}"#.to_owned(),
                cost: 7,
            }),
            ..Task::default()
        };
        let text = format!("{task:?}");
        assert!(
            text.contains("t-1") && text.contains("orders") && text.contains("cost: 7"),
            "{text}"
        );
        for secret in ["secret-token", "alice@example.com", "alice-handle", "bob@"] {
            assert!(!text.contains(secret), "{text}");
        }
        let unset = format!("{:?}", Task::default());
        assert!(unset.contains("identifier: None"), "{unset}");
    }

    #[test]
    fn append_rows_debug_shows_only_the_count() {
        let request = AppendRowsRequest {
            task_id: "t-1".to_owned(),
            lease_token: "secret-token".to_owned(),
            seq: 3,
            rows: vec![r#"{"email":"alice@example.com"}"#.to_owned(); 2],
        };
        let text = format!("{request:?}");
        assert!(
            text.contains("<2 redacted>") && text.contains("seq: 3"),
            "{text}"
        );
        assert!(
            !text.contains("alice") && !text.contains("secret-token"),
            "{text}"
        );
    }

    #[test]
    fn restriction_debug_hides_the_subject() {
        let restriction = Restriction {
            id: "r-1".to_owned(),
            subject_id: "alice@example.com".to_owned(),
            purpose: "marketing".to_owned(),
            ..Restriction::default()
        };
        let text = format!("{restriction:?}");
        assert!(text.contains("r-1") && text.contains("marketing"), "{text}");
        assert!(!text.contains("alice"), "{text}");
    }
}
