//! Time source, injected so lease expiry can be tested.

use time::OffsetDateTime;

/// Supplies the current instant to the engine.
pub trait Clock: Send + Sync {
    /// Returns the current time in UTC.
    fn now(&self) -> OffsetDateTime;
}
