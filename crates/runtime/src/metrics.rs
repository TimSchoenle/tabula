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

/// Registers descriptions for every series above. Call once after installing a recorder.
pub fn describe() {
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
}
