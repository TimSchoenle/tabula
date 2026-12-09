//! Legal status transitions and the phase order of each job kind.

use std::fmt;

use crate::model::{JobKind, JobStatus, TaskPhase, TaskStatus};

/// Error returned for a transition the state machine does not allow.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("illegal transition from {from:?} to {to:?}")]
#[non_exhaustive]
pub struct TransitionError<S: fmt::Debug> {
    /// The current state.
    pub from: S,
    /// The requested state.
    pub to: S,
}

/// Checks a job status transition.
///
/// # Errors
/// Returns [`TransitionError`] for any pair not listed in the state machine. Terminal states
/// have no outgoing transitions.
pub fn job_transition(
    from: JobStatus,
    to: JobStatus,
) -> Result<JobStatus, TransitionError<JobStatus>> {
    use JobStatus::{Cancelled, Failed, Queued, Running, Succeeded};
    match (from, to) {
        (Queued, Running | Cancelled) | (Running, Succeeded | Failed | Cancelled) => Ok(to),
        _ => Err(TransitionError { from, to }),
    }
}

/// Checks a task status transition.
///
/// `Leased -> Leased` is the reclaim of a task whose lease expired; the caller must bump the
/// attempt count when it does.
///
/// # Errors
/// Returns [`TransitionError`] for any pair not listed in the state machine. Terminal states
/// have no outgoing transitions.
pub fn task_transition(
    from: TaskStatus,
    to: TaskStatus,
) -> Result<TaskStatus, TransitionError<TaskStatus>> {
    use TaskStatus::{Cancelled, Done, Failed, Leased, Queued};
    match (from, to) {
        (Queued, Leased | Cancelled) | (Leased, Leased | Done | Queued | Failed | Cancelled) => {
            Ok(to)
        }
        _ => Err(TransitionError { from, to }),
    }
}

/// The phase that follows `phase` in a job of `kind`, or `None` at the end of the pipeline.
///
/// An export runs `Plan -> SectionPlan -> Extract -> Assemble -> Deliver`; an erasure runs
/// `Plan -> Erase -> Verify -> SectionVerify -> Finalize`.
///
/// The singleton phases (`Plan`, `Verify`, `Assemble`, `Deliver`, `Finalize`) call no section:
/// every call into a section runs in a fan-out task in that section's class.
#[must_use]
pub const fn next_phase(kind: JobKind, phase: TaskPhase) -> Option<TaskPhase> {
    match (kind, phase) {
        (JobKind::Export, TaskPhase::Plan) => Some(TaskPhase::SectionPlan),
        (JobKind::Export, TaskPhase::SectionPlan) => Some(TaskPhase::Extract),
        (JobKind::Export, TaskPhase::Extract) => Some(TaskPhase::Assemble),
        (JobKind::Export, TaskPhase::Assemble) => Some(TaskPhase::Deliver),
        (JobKind::Erase, TaskPhase::Plan) => Some(TaskPhase::Erase),
        (JobKind::Erase, TaskPhase::Erase) => Some(TaskPhase::Verify),
        (JobKind::Erase, TaskPhase::Verify) => Some(TaskPhase::SectionVerify),
        (JobKind::Erase, TaskPhase::SectionVerify) => Some(TaskPhase::Finalize),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const JOB_STATUSES: [JobStatus; 5] = [
        JobStatus::Queued,
        JobStatus::Running,
        JobStatus::Succeeded,
        JobStatus::Failed,
        JobStatus::Cancelled,
    ];

    const TASK_STATUSES: [TaskStatus; 5] = [
        TaskStatus::Queued,
        TaskStatus::Leased,
        TaskStatus::Done,
        TaskStatus::Failed,
        TaskStatus::Cancelled,
    ];

    fn job_legal(from: JobStatus, to: JobStatus) -> bool {
        matches!(
            (from, to),
            (JobStatus::Queued, JobStatus::Running | JobStatus::Cancelled)
                | (
                    JobStatus::Running,
                    JobStatus::Succeeded | JobStatus::Failed | JobStatus::Cancelled
                )
        )
    }

    fn task_legal(from: TaskStatus, to: TaskStatus) -> bool {
        matches!(
            (from, to),
            (
                TaskStatus::Queued,
                TaskStatus::Leased | TaskStatus::Cancelled
            ) | (
                TaskStatus::Leased,
                TaskStatus::Leased
                    | TaskStatus::Done
                    | TaskStatus::Queued
                    | TaskStatus::Failed
                    | TaskStatus::Cancelled
            )
        )
    }

    #[test]
    fn job_transitions_match_the_table_for_every_pair() {
        for from in JOB_STATUSES {
            for to in JOB_STATUSES {
                let result = job_transition(from, to);
                if job_legal(from, to) {
                    assert_eq!(result, Ok(to), "{from:?} -> {to:?} should be legal");
                } else {
                    assert_eq!(
                        result,
                        Err(TransitionError { from, to }),
                        "{from:?} -> {to:?} should be illegal"
                    );
                }
            }
        }
    }

    #[test]
    fn task_transitions_match_the_table_for_every_pair() {
        for from in TASK_STATUSES {
            for to in TASK_STATUSES {
                let result = task_transition(from, to);
                if task_legal(from, to) {
                    assert_eq!(result, Ok(to), "{from:?} -> {to:?} should be legal");
                } else {
                    assert_eq!(
                        result,
                        Err(TransitionError { from, to }),
                        "{from:?} -> {to:?} should be illegal"
                    );
                }
            }
        }
    }

    #[test]
    fn terminal_job_states_never_move() {
        for from in JOB_STATUSES.into_iter().filter(|s| s.is_terminal()) {
            for to in JOB_STATUSES {
                assert!(
                    job_transition(from, to).is_err(),
                    "{from:?} must not move to {to:?}"
                );
            }
        }
    }

    #[test]
    fn terminal_task_states_never_move() {
        for from in TASK_STATUSES.into_iter().filter(|s| s.is_terminal()) {
            for to in TASK_STATUSES {
                assert!(
                    task_transition(from, to).is_err(),
                    "{from:?} must not move to {to:?}"
                );
            }
        }
    }

    #[test]
    fn export_pipeline_order() {
        assert_eq!(
            next_phase(JobKind::Export, TaskPhase::Plan),
            Some(TaskPhase::SectionPlan)
        );
        assert_eq!(
            next_phase(JobKind::Export, TaskPhase::SectionPlan),
            Some(TaskPhase::Extract)
        );
        assert_eq!(
            next_phase(JobKind::Export, TaskPhase::Extract),
            Some(TaskPhase::Assemble)
        );
        assert_eq!(
            next_phase(JobKind::Export, TaskPhase::Assemble),
            Some(TaskPhase::Deliver)
        );
        assert_eq!(next_phase(JobKind::Export, TaskPhase::Deliver), None);
    }

    #[test]
    fn erase_pipeline_order() {
        assert_eq!(
            next_phase(JobKind::Erase, TaskPhase::Plan),
            Some(TaskPhase::Erase)
        );
        assert_eq!(
            next_phase(JobKind::Erase, TaskPhase::Erase),
            Some(TaskPhase::Verify)
        );
        assert_eq!(
            next_phase(JobKind::Erase, TaskPhase::Verify),
            Some(TaskPhase::SectionVerify)
        );
        assert_eq!(
            next_phase(JobKind::Erase, TaskPhase::SectionVerify),
            Some(TaskPhase::Finalize)
        );
        assert_eq!(next_phase(JobKind::Erase, TaskPhase::Finalize), None);
    }

    #[test]
    fn phases_outside_a_kind_have_no_successor() {
        assert_eq!(next_phase(JobKind::Erase, TaskPhase::Extract), None);
        assert_eq!(next_phase(JobKind::Erase, TaskPhase::SectionPlan), None);
        assert_eq!(next_phase(JobKind::Export, TaskPhase::SectionVerify), None);
        assert_eq!(next_phase(JobKind::Export, TaskPhase::Erase), None);
    }
}
