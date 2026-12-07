//! Response deadlines (Art. 12(3) GDPR): one month from receipt, extendable once by at most two
//! further months, with the reason told to the subject.

use std::fmt;

use time::{Date, Month, OffsetDateTime};

/// Months a controller has to act on a request.
pub const RESPONSE_MONTHS: u8 = 1;

/// Months a deadline may be extended by, at most, beyond the original one.
pub const MAX_EXTENSION_MONTHS: u8 = 2;

/// Longest extension reason accepted, in characters.
pub const MAX_REASON_CHARS: usize = 512;

/// `at` plus `months` calendar months, at the same time of day and offset. A day past the end of
/// the target month falls on its last day: 31 January plus one month is 28 (or 29) February.
#[must_use]
pub fn add_months(at: OffsetDateTime, months: u8) -> OffsetDateTime {
    let total = i32::from(u8::from(at.month())) - 1 + i32::from(months);
    let year = at.year() + total.div_euclid(12);
    let month = u8::try_from(total.rem_euclid(12) + 1)
        .ok()
        .and_then(|m| Month::try_from(m).ok())
        .unwrap_or(Month::December);
    let day = at.day().min(month.length(year));
    match Date::from_calendar_date(year, month, day) {
        Ok(date) => at.replace_date(date),
        // Only a year outside `time`'s range lands here; the latest representable date is the
        // closest answer.
        Err(_) => at.replace_date(Date::MAX),
    }
}

/// The deadline of a request received at `received`: one month later.
///
/// ```
/// use tabula_core::statutory_deadline;
/// use time::macros::datetime;
///
/// assert_eq!(statutory_deadline(datetime!(2026-03-14 9:00 UTC)), datetime!(2026-04-14 9:00 UTC));
/// // No 31 April: the end of the shorter month.
/// assert_eq!(statutory_deadline(datetime!(2026-03-31 9:00 UTC)), datetime!(2026-04-30 9:00 UTC));
/// ```
#[must_use]
pub fn statutory_deadline(received: OffsetDateTime) -> OffsetDateTime {
    add_months(received, RESPONSE_MONTHS)
}

/// The latest a deadline first set to `original` may be extended to.
#[must_use]
pub fn latest_extension(original: OffsetDateTime) -> OffsetDateTime {
    add_months(original, MAX_EXTENSION_MONTHS)
}

/// Why a deadline was extended, as told to the subject. Free text from the host; it must not
/// contain the subject's personal data, since it is kept with the job after the subject is
/// erased.
#[derive(Clone, PartialEq, Eq)]
pub struct ExtensionReason(String);

/// A blank reason, or one longer than [`MAX_REASON_CHARS`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("an extension reason is 1 to {MAX_REASON_CHARS} characters, not blank, without NUL")]
pub struct InvalidReason;

impl ExtensionReason {
    /// A reason from `text`.
    ///
    /// # Errors
    /// [`InvalidReason`] if `text` is blank, longer than [`MAX_REASON_CHARS`] characters, or
    /// holds a NUL character, which Postgres text cannot store.
    pub fn new(text: impl Into<String>) -> Result<Self, InvalidReason> {
        let text = text.into();
        if text.trim().is_empty() || text.chars().count() > MAX_REASON_CHARS || text.contains('\0')
        {
            return Err(InvalidReason);
        }
        Ok(Self(text))
    }

    /// The text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for ExtensionReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ExtensionReason").field(&self.0).finish()
    }
}

/// A recorded extension.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DeadlineExtension {
    /// The deadline before the extension.
    pub original_deadline: OffsetDateTime,
    /// When the deadline was extended.
    pub extended_at: OffsetDateTime,
    /// Why, as told to the subject.
    pub reason: ExtensionReason,
}

/// What [`crate::JobStore::extend_deadline`] did.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExtendOutcome {
    /// The deadline is now the one asked for.
    Extended,
    /// No such job.
    NotFound,
    /// The job has ended; its deadline no longer matters.
    Ended,
    /// The job has no deadline to extend.
    NoDeadline,
    /// The deadline has passed: an extension must be decided, and told, within the first month.
    PastDeadline,
    /// The deadline was extended before; Art. 12(3) allows one extension.
    AlreadyExtended,
    /// The new deadline is not after the current one.
    NotLater,
    /// The new deadline is more than two months after the original one; the latest allowed is
    /// given.
    TooLate {
        /// The latest deadline allowed.
        latest: OffsetDateTime,
    },
}

/// Checks an extension of a job whose deadline is `deadline` to `until` at `now`, given whether
/// it was extended before. Stores call this so every backend applies the same rule.
///
/// # Errors
/// The [`ExtendOutcome`] that refuses it.
pub fn check_extension(
    deadline: Option<OffsetDateTime>,
    extended: bool,
    until: OffsetDateTime,
    now: OffsetDateTime,
) -> Result<(), ExtendOutcome> {
    let Some(deadline) = deadline else {
        return Err(ExtendOutcome::NoDeadline);
    };
    if extended {
        return Err(ExtendOutcome::AlreadyExtended);
    }
    if now >= deadline {
        return Err(ExtendOutcome::PastDeadline);
    }
    if until <= deadline {
        return Err(ExtendOutcome::NotLater);
    }
    let latest = latest_extension(deadline);
    if until > latest {
        return Err(ExtendOutcome::TooLate { latest });
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use time::macros::datetime;

    use super::*;

    #[test]
    fn a_month_later_falls_on_the_same_day_or_the_month_end() {
        assert_eq!(
            statutory_deadline(datetime!(2026-03-15 10:00 UTC)),
            datetime!(2026-04-15 10:00 UTC)
        );
        assert_eq!(
            add_months(datetime!(2026-01-31 10:00 UTC), 1),
            datetime!(2026-02-28 10:00 UTC)
        );
        assert_eq!(
            add_months(datetime!(2028-01-31 10:00 UTC), 1),
            datetime!(2028-02-29 10:00 UTC)
        );
        assert_eq!(
            add_months(datetime!(2026-12-31 23:00 +02:00), 2),
            datetime!(2027-02-28 23:00 +02:00)
        );
        assert_eq!(
            latest_extension(datetime!(2026-11-30 0:00 UTC)),
            datetime!(2027-01-30 0:00 UTC)
        );
    }

    #[test]
    fn an_extension_is_once_in_time_later_and_within_two_months() {
        let deadline = datetime!(2026-04-15 0:00 UTC);
        let now = datetime!(2026-04-01 0:00 UTC);
        let ok = datetime!(2026-06-15 0:00 UTC);
        assert_eq!(check_extension(Some(deadline), false, ok, now), Ok(()));
        assert_eq!(
            check_extension(None, false, ok, now),
            Err(ExtendOutcome::NoDeadline)
        );
        assert_eq!(
            check_extension(Some(deadline), true, ok, now),
            Err(ExtendOutcome::AlreadyExtended)
        );
        assert_eq!(
            check_extension(Some(deadline), false, ok, deadline),
            Err(ExtendOutcome::PastDeadline)
        );
        assert_eq!(
            check_extension(Some(deadline), false, deadline, now),
            Err(ExtendOutcome::NotLater)
        );
        assert_eq!(
            check_extension(Some(deadline), false, ok + time::Duration::SECOND, now),
            Err(ExtendOutcome::TooLate { latest: ok })
        );
    }

    #[test]
    fn a_reason_is_not_blank_and_not_too_long() {
        assert!(ExtensionReason::new("complex request").is_ok());
        assert_eq!(ExtensionReason::new("  "), Err(InvalidReason));
        assert_eq!(
            ExtensionReason::new("x".repeat(MAX_REASON_CHARS + 1)),
            Err(InvalidReason)
        );
        assert!(ExtensionReason::new("ä".repeat(MAX_REASON_CHARS)).is_ok());
    }
}
