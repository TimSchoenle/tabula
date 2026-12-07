//! Time windows as partitions, for APIs that filter by a created or updated time.

use std::time::Duration;

use serde_json::json;
use tabula_core::{Partition, SectionError};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;

/// Most windows [`time_windows`] produces: a plan beyond it would put more tasks in the queue
/// than one subject's processor data warrants.
pub const MAX_WINDOWS: usize = 10_000;

/// One window `[from, to)`, as [`time_windows`] wrote it into a partition's bounds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Window {
    /// Start, inclusive.
    pub from: OffsetDateTime,
    /// End, exclusive.
    pub to: OffsetDateTime,
}

impl Window {
    /// Reads the window back from a partition [`time_windows`] produced.
    ///
    /// # Errors
    /// A permanent [`SectionError`] when the bounds are not such a window.
    pub fn from_partition(partition: &Partition) -> Result<Self, SectionError> {
        let read = |key: &str| {
            partition
                .bounds
                .get(key)
                .and_then(serde_json::Value::as_str)
                .and_then(|text| OffsetDateTime::parse(text, &Rfc3339).ok())
        };
        match (read("from"), read("to")) {
            (Some(from), Some(to)) if from < to => Ok(Self { from, to }),
            _ => Err(SectionError::permanent(
                "partition bounds are not a time window",
            )),
        }
    }
}

/// Splits `[from, as_of)` into consecutive windows of at most `max_span`.
///
/// Each window is a partition with bounds `{"from": <RFC 3339>, "to": <RFC 3339>}` and cost 1.
/// Smaller windows make a failed partition cheaper to redo, since a retry starts the partition
/// over.
///
/// An empty range gives no windows.
///
/// # Errors
/// A permanent [`SectionError`] for a zero `max_span`, or a range that needs more than
/// [`MAX_WINDOWS`] windows.
pub fn time_windows(
    from: OffsetDateTime,
    as_of: OffsetDateTime,
    max_span: Duration,
) -> Result<Vec<Partition>, SectionError> {
    if max_span.is_zero() {
        return Err(SectionError::permanent("time window span must be positive"));
    }
    let span = time::Duration::try_from(max_span)
        .map_err(|_| SectionError::permanent("time window span is too large"))?;
    let mut windows = Vec::new();
    let mut start = from;
    while start < as_of {
        if windows.len() == MAX_WINDOWS {
            return Err(SectionError::permanent(format!(
                "time range needs more than {MAX_WINDOWS} windows"
            )));
        }
        let end = start.checked_add(span).map_or(as_of, |end| end.min(as_of));
        windows.push(Partition {
            bounds: json!({ "from": format(start)?, "to": format(end)? }),
            cost: 1,
        });
        start = end;
    }
    Ok(windows)
}

fn format(at: OffsetDateTime) -> Result<String, SectionError> {
    at.format(&Rfc3339)
        .map_err(|_| SectionError::permanent("time window bound cannot be formatted"))
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    #[test]
    fn covers_the_range_without_gaps() {
        let from = datetime!(2026-01-01 0:00 UTC);
        let as_of = datetime!(2026-01-03 12:00 UTC);
        let windows = time_windows(from, as_of, Duration::from_hours(24)).expect("windows");
        let windows: Vec<_> = windows
            .iter()
            .map(|partition| Window::from_partition(partition).expect("a window"))
            .collect();
        assert_eq!(windows.len(), 3);
        assert_eq!(windows[0].from, from);
        assert_eq!(windows[2].to, as_of);
        for pair in windows.windows(2) {
            assert_eq!(pair[0].to, pair[1].from);
        }
    }

    #[test]
    fn refuses_degenerate_input() {
        let at = datetime!(2026-01-01 0:00 UTC);
        assert_eq!(time_windows(at, at, Duration::from_secs(1)), Ok(Vec::new()));
        assert_eq!(
            time_windows(at + time::Duration::DAY, at, Duration::from_secs(1)),
            Ok(Vec::new())
        );
        assert!(time_windows(at, at + time::Duration::DAY, Duration::ZERO).is_err());
        assert!(time_windows(at, at + time::Duration::DAY, Duration::from_secs(1)).is_err());
        assert!(
            Window::from_partition(&Partition {
                bounds: json!({ "from": "x" }),
                cost: 1
            })
            .is_err()
        );
    }
}
