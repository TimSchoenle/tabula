//! The runtime's metric names, and their descriptions for the host's recorder.

/// Tasks claimed, labelled by `class`.
pub const TASKS_CLAIMED: &str = "tabula_tasks_claimed_total";
/// Time from claim to settle, labelled by `class` and `section`.
pub const TASK_DURATION: &str = "tabula_task_duration_seconds";
/// Tasks stopped because the worker lost its lease.
pub const LEASE_LOST: &str = "tabula_lease_lost_total";
/// Failed task attempts, labelled by `class`.
pub const TASK_FAILURES: &str = "tabula_task_failures_total";
/// Task attempts deferred because their source was not ready, labelled by `section`.
pub const TASK_DEFERRALS: &str = "tabula_task_deferrals_total";
/// Export artifacts purged, labelled by `reason`.
pub const ARTIFACTS_PURGED: &str = "tabula_artifacts_purged_total";
/// Ended jobs deleted after their retention.
pub const JOBS_PRUNED: &str = "tabula_jobs_pruned_total";

// The facade when the `metrics` feature is on (the default); otherwise the same calls compile to
// nothing, with their arguments still evaluated so no label is left unused.
#[cfg(feature = "metrics")]
macro_rules! counter {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {
        ::metrics::counter!($name $(, $key => $value)*)
    };
}
#[cfg(not(feature = "metrics"))]
macro_rules! counter {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {{
        let _ = ($name, $(($key, $value)),*);
        $crate::metrics::Noop
    }};
}
#[cfg(feature = "metrics")]
macro_rules! histogram {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {
        ::metrics::histogram!($name $(, $key => $value)*)
    };
}
#[cfg(not(feature = "metrics"))]
macro_rules! histogram {
    ($name:expr $(, $key:expr => $value:expr)* $(,)?) => {{
        let _ = ($name, $(($key, $value)),*);
        $crate::metrics::Noop
    }};
}
pub(crate) use {counter, histogram};

/// What [`counter!`] and [`histogram!`] return without the `metrics` feature.
#[cfg(not(feature = "metrics"))]
pub(crate) struct Noop;

#[cfg(not(feature = "metrics"))]
impl Noop {
    #[expect(clippy::unused_self, reason = "stands in for the facade's handle")]
    pub(crate) const fn increment(&self, _: u64) {}
    #[expect(clippy::unused_self, reason = "stands in for the facade's handle")]
    pub(crate) const fn record(&self, _: f64) {}
}

/// Registers descriptions for every series above. Call once after installing a recorder. Does
/// nothing without the `metrics` feature.
pub fn describe() {
    #[cfg(feature = "metrics")]
    {
        ::metrics::describe_counter!(
            TASKS_CLAIMED,
            "Data-subject-request tasks claimed by this worker."
        );
        ::metrics::describe_histogram!(
            TASK_DURATION,
            ::metrics::Unit::Seconds,
            "Time from claiming a data-subject-request task to settling it."
        );
        ::metrics::describe_counter!(LEASE_LOST, "Tasks abandoned because their lease was lost.");
        ::metrics::describe_counter!(
            TASK_FAILURES,
            "Data-subject-request task attempts that failed."
        );
        ::metrics::describe_counter!(
            TASK_DEFERRALS,
            "Data-subject-request task attempts deferred because their source was not ready."
        );
        ::metrics::describe_counter!(
            ARTIFACTS_PURGED,
            "Export artifacts whose blob was deleted, by reason."
        );
        ::metrics::describe_counter!(
            JOBS_PRUNED,
            "Ended jobs deleted after their retention, with their tasks, parts and artifacts."
        );
    }
}
