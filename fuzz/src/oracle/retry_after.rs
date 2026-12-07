//! `tabula_http::retry_after`, the reading of a processor's `Retry-After` header: delay seconds
//! or an HTTP date, relative to a given clock.
//!
//! # Oracle
//!
//! - No header, or more than one, reads as `None`.
//! - A value that is not visible ASCII (tab and space allowed) reads as `None`.
//! - A value that is, around its surrounding whitespace, nothing but digits reads as that many
//!   seconds, and anything too large for a `u64` or beyond `MAX_RETRY_AFTER` as the cap.
//! - A date the oracle wrote itself with `httpdate::fmt_http_date` reads as the time from the
//!   clock to it, zero when it lies in the past, capped.
//! - Any other value reads as the date `httpdate` parses from it, relative to the clock and
//!   capped, or as `None` when it is not one.
//!
//! # Input
//!
//! One directive per line, the value unescaped: `n:=secs` sets the clock in seconds after the
//! Unix epoch (default 1 000 000 000), `h:=value` adds a `Retry-After` header with that raw
//! value, and `d:=secs` adds one holding the HTTP date at that many seconds after the epoch.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use http::{HeaderMap, HeaderValue, header};
use tabula_http::{MAX_RETRY_AFTER, retry_after};

use crate::support::{directives, uint};

/// The latest instant an HTTP date can spell: 9999-12-31T23:59:59Z.
const LAST_DATE: u64 = 253_402_300_799;

/// What the oracle knows about the one header it may have added.
enum Value {
    Raw(Vec<u8>),
    Date(u64),
}

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When the parser disagrees with the model.
pub fn check(data: &str) {
    let mut now = 1_000_000_000;
    let mut headers = HeaderMap::new();
    let mut added = Vec::new();
    for directive in directives(data) {
        match directive.kind {
            "n" => now = uint(&directive.value).min(LAST_DATE),
            "h" => {
                if let Ok(value) = HeaderValue::from_bytes(&directive.value) {
                    headers.append(header::RETRY_AFTER, value);
                    added.push(Value::Raw(directive.value.clone()));
                }
            }
            "d" => {
                let at = uint(&directive.value).min(LAST_DATE);
                let text = httpdate::fmt_http_date(UNIX_EPOCH + Duration::from_secs(at));
                let value = HeaderValue::from_str(&text).expect("an HTTP date is a header value");
                headers.append(header::RETRY_AFTER, value);
                added.push(Value::Date(at));
            }
            _ => {}
        }
    }
    let clock = UNIX_EPOCH + Duration::from_secs(now);
    let read = retry_after(&headers, clock);
    let [only] = added.as_slice() else {
        assert_eq!(read, None, "{} headers must read as None", added.len());
        return;
    };
    if let Some(after) = read {
        assert!(after <= MAX_RETRY_AFTER, "{after:?} is above the cap");
    }
    match only {
        Value::Date(at) => {
            let expected = Duration::from_secs(at.saturating_sub(now)).min(MAX_RETRY_AFTER);
            assert_eq!(read, Some(expected), "the date at {at}s, read at {now}s");
        }
        Value::Raw(raw) => raw_value(raw, read, clock),
    }
}

fn raw_value(raw: &[u8], read: Option<Duration>, clock: SystemTime) {
    let visible = raw.iter().all(|&b| b == b'\t' || (0x20..0x7f).contains(&b));
    if !visible {
        assert_eq!(read, None, "{raw:?} is not visible ASCII");
        return;
    }
    let text = std::str::from_utf8(raw).expect("visible ASCII is UTF-8");
    let trimmed = text.trim_matches([' ', '\t']);
    if !trimmed.is_empty() && trimmed.bytes().all(|b| b.is_ascii_digit()) {
        let expected = trimmed
            .parse::<u64>()
            .map_or(MAX_RETRY_AFTER, Duration::from_secs)
            .min(MAX_RETRY_AFTER);
        assert_eq!(read, Some(expected), "delay seconds {trimmed:?}");
        return;
    }
    // Not delay seconds: the only other accepted form is a date, read relative to the clock, and
    // a value that is not one reads as `None`.
    let expected = httpdate::parse_http_date(trimmed).ok().map(|at| {
        at.duration_since(clock)
            .unwrap_or(Duration::ZERO)
            .min(MAX_RETRY_AFTER)
    });
    assert_eq!(read, expected, "the date {trimmed:?}");
}
