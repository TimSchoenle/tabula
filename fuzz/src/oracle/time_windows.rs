//! `tabula_http::time_windows` and `Window::from_partition`, which split a time range into the
//! partitions of an API section and read them back.
//!
//! # Oracle
//!
//! For a span of zero, or one too large for `time::Duration`, the split fails. Otherwise the
//! oracle counts the windows itself, in nanoseconds: none for an empty range, and
//! `ceil(range / span)` otherwise, which fails when it exceeds `MAX_WINDOWS`. The windows it
//! accepts must read back through `Window::from_partition`, start at `from`, end at `as_of`,
//! follow one another without a gap or an overlap, and each span exactly `span` except the
//! last, which is no longer. Each costs 1.
//!
//! # Input
//!
//! One directive per line: `f:=secs` and `a:=secs` set `from` and `as_of` in seconds after the
//! Unix epoch, a leading `-` for before it (clamped to years 1 to 9998), `s:=secs` and `n:=nanos`
//! set the span's parts, and `o:=minutes` sets the UTC offset both instants are written in
//! (clamped to +-23:59). A `w:` line runs the check with what is set so far.

use std::time::Duration;

use tabula_http::{MAX_WINDOWS, Window, time_windows};
use time::{OffsetDateTime, UtcOffset};

use crate::support::{directives, uint};

/// 0001-01-02 and 9998-12-31, in Unix seconds: far enough inside RFC 3339's years that any
/// offset still formats.
const EARLIEST: i64 = -62_135_510_400;
const LATEST: i64 = 253_370_678_400;

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When the split disagrees with the model.
pub fn check(data: &str) {
    let (mut from, mut as_of, mut secs, mut nanos, mut offset) = (0, 3_600, 600, 0, 0);
    for directive in directives(data) {
        match directive.kind {
            "f" => from = signed(&directive.value),
            "a" => as_of = signed(&directive.value),
            "s" => secs = uint(&directive.value),
            "n" => nanos = u32::try_from(uint(&directive.value) % 1_000_000_000).unwrap_or(0),
            "o" => offset = signed(&directive.value).clamp(-1_439, 1_439),
            "w" => split(from, as_of, Duration::new(secs, nanos), offset),
            _ => {}
        }
    }
}

fn signed(value: &[u8]) -> i64 {
    let (negative, digits) = match value.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, value),
    };
    let magnitude = i64::try_from(uint(digits)).unwrap_or(i64::MAX);
    if negative { -magnitude } else { magnitude }
}

fn instant(secs: i64, offset: UtcOffset) -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(secs.clamp(EARLIEST, LATEST))
        .expect("clamped into range")
        .to_offset(offset)
}

fn split(from: i64, as_of: i64, span: Duration, offset_minutes: i64) {
    let offset = UtcOffset::from_whole_seconds(
        i32::try_from(offset_minutes * 60).expect("clamped to a day"),
    )
    .expect("clamped to a day");
    let (from, as_of) = (instant(from, offset), instant(as_of, offset));
    let result = time_windows(from, as_of, span);

    let span_nanos = span.as_nanos();
    if span.is_zero() || i64::try_from(span.as_secs()).is_err() {
        assert!(result.is_err(), "span {span:?} must be refused");
        return;
    }
    let range = (as_of - from).whole_nanoseconds();
    let count = if range <= 0 {
        0
    } else {
        u128::try_from(range)
            .expect("positive")
            .div_ceil(span_nanos)
    };
    if count > MAX_WINDOWS as u128 {
        assert!(result.is_err(), "{count} windows must be refused");
        return;
    }
    let partitions = result.expect("a range within the window limit splits");
    assert_eq!(partitions.len() as u128, count, "window count");
    let mut expected_start = from;
    for (index, partition) in partitions.iter().enumerate() {
        assert_eq!(partition.cost, 1);
        let window = Window::from_partition(partition).expect("a window reads back");
        assert_eq!(
            window.from, expected_start,
            "window {index} starts where the last ended"
        );
        let length = u128::try_from((window.to - window.from).whole_nanoseconds())
            .expect("a window ends after it starts");
        if index + 1 == partitions.len() {
            assert!(
                length <= span_nanos,
                "the last window is no longer than the span"
            );
            assert_eq!(window.to, as_of, "the last window ends at as_of");
        } else {
            assert_eq!(length, span_nanos, "window {index} spans exactly the span");
        }
        expected_start = window.to;
    }
}
