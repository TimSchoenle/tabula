//! Worker capabilities: which task classes a worker claims, and how much it takes on.

use std::num::NonZeroU32;
use std::time::Duration;

use crate::model::TaskClass;

/// Error returned for a [`WorkerProfile`] that cannot run.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProfileError {
    /// The profile claims no task class, so it could never claim anything.
    #[error("worker profile must claim at least one task class")]
    NoClasses,
    /// The same class is listed twice.
    #[error("worker profile lists task class {0} more than once")]
    DuplicateClass(TaskClass),
    /// No task fits a zero cost limit, so the worker could never claim anything.
    #[error("max_task_cost must be at least 1")]
    ZeroMaxCost,
    /// The lease covers fewer than three heartbeats. One late heartbeat would then let another
    /// worker take a live task.
    #[error("lease {lease:?} must be at least three heartbeat intervals ({heartbeat:?} each)")]
    LeaseTooShort {
        /// The configured lease.
        lease: Duration,
        /// The configured heartbeat interval.
        heartbeat: Duration,
    },
}

/// What one worker is willing to run.
///
/// With the `serde` feature it reads from configuration, every field required and the lease
/// written as a duration (`5m`); call [`validate`](Self::validate) after loading.
#[derive(Clone, Debug, PartialEq, Eq)]
#[cfg_attr(
    feature = "serde",
    derive(serde::Serialize, serde::Deserialize),
    serde(deny_unknown_fields)
)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct WorkerProfile {
    /// Task classes this worker claims.
    #[cfg_attr(
        feature = "describe",
        config(element_scalar_from = "crate::config::TaskClassText")
    )]
    pub classes: Vec<TaskClass>,
    /// Tasks run at once.
    pub concurrency: NonZeroU32,
    /// Largest task cost this worker will claim.
    #[cfg_attr(feature = "describe", config(range(min = 1)))]
    pub max_task_cost: u64,
    /// How long a claimed task may go without a heartbeat before another worker may take it.
    #[cfg_attr(feature = "serde", serde(with = "terrace_scalars::duration"))]
    #[cfg_attr(
        feature = "describe",
        config(scalar_from = "terrace_scalars::DurationText")
    )]
    pub lease: Duration,
}

impl WorkerProfile {
    /// A worker claiming `classes`, running `concurrency` tasks at once, none costing more than
    /// `max_task_cost`, each leased for `lease`.
    #[must_use]
    pub const fn new(
        classes: Vec<TaskClass>,
        concurrency: NonZeroU32,
        max_task_cost: u64,
        lease: Duration,
    ) -> Self {
        Self {
            classes,
            concurrency,
            max_task_cost,
            lease,
        }
    }

    /// Checks the profile against the heartbeat interval the runtime will use.
    ///
    /// # Errors
    /// Returns [`ProfileError::NoClasses`] for an empty class list,
    /// [`ProfileError::DuplicateClass`] for a repeated class,
    /// [`ProfileError::ZeroMaxCost`] for a zero cost limit, and
    /// [`ProfileError::LeaseTooShort`] when `lease` is less than three `heartbeat` intervals.
    pub fn validate(&self, heartbeat: Duration) -> Result<(), ProfileError> {
        if self.classes.is_empty() {
            return Err(ProfileError::NoClasses);
        }
        for (index, class) in self.classes.iter().enumerate() {
            if self.classes[..index].contains(class) {
                return Err(ProfileError::DuplicateClass(class.clone()));
            }
        }
        if self.max_task_cost == 0 {
            return Err(ProfileError::ZeroMaxCost);
        }
        if self.lease < heartbeat.saturating_mul(3) {
            return Err(ProfileError::LeaseTooShort {
                lease: self.lease,
                heartbeat,
            });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn class(name: &str) -> TaskClass {
        TaskClass::new(name).expect("test class name is valid")
    }

    fn profile() -> WorkerProfile {
        WorkerProfile::new(
            vec![class("extract.light")],
            NonZeroU32::new(2).expect("nonzero"),
            1_000,
            Duration::from_secs(30),
        )
    }

    const HEARTBEAT: Duration = Duration::from_secs(10);

    #[cfg(feature = "serde")]
    #[test]
    fn reads_and_writes_configuration() {
        let text =
            r#"{"classes":["extract.light"],"concurrency":2,"max_task_cost":1000,"lease":"30s"}"#;
        let read: WorkerProfile = serde_json::from_str(text).expect("reads");
        assert_eq!(read, profile());
        assert_eq!(serde_json::to_string(&read).expect("writes"), text);
        for wrong in [
            r#"{"classes":["Extract"],"concurrency":2,"max_task_cost":1,"lease":"30s"}"#,
            r#"{"classes":[],"concurrency":0,"max_task_cost":1,"lease":"30s"}"#,
            r#"{"classes":[],"concurrency":2,"max_task_cost":1,"lease":"30"}"#,
            r#"{"classes":[],"concurrency":2,"max_task_cost":1,"lease":"30s","extra":1}"#,
        ] {
            assert!(
                serde_json::from_str::<WorkerProfile>(wrong).is_err(),
                "{wrong}"
            );
        }
    }

    #[test]
    fn accepts_a_profile_with_classes_and_a_long_enough_lease() {
        assert_eq!(profile().validate(HEARTBEAT), Ok(()));
    }

    #[test]
    fn rejects_an_empty_class_list() {
        let mut p = profile();
        p.classes.clear();
        assert_eq!(p.validate(HEARTBEAT), Err(ProfileError::NoClasses));
    }

    #[test]
    fn rejects_a_lease_equal_to_the_heartbeat_interval() {
        let mut p = profile();
        p.lease = HEARTBEAT;
        assert_eq!(
            p.validate(HEARTBEAT),
            Err(ProfileError::LeaseTooShort {
                lease: HEARTBEAT,
                heartbeat: HEARTBEAT,
            })
        );
    }

    #[test]
    fn rejects_a_lease_shorter_than_the_heartbeat_interval() {
        let mut p = profile();
        p.lease = Duration::from_secs(5);
        assert!(matches!(
            p.validate(HEARTBEAT),
            Err(ProfileError::LeaseTooShort { .. })
        ));
    }

    /// Pins a lease of two heartbeats: a single late beat let another worker take a live task.
    #[test]
    fn rejects_a_lease_shorter_than_three_heartbeats() {
        let mut p = profile();
        p.lease = HEARTBEAT * 2;
        assert!(matches!(
            p.validate(HEARTBEAT),
            Err(ProfileError::LeaseTooShort { .. })
        ));
    }

    #[test]
    fn rejects_a_class_listed_twice() {
        let mut p = profile();
        p.classes.push(class("extract.light"));
        assert_eq!(
            p.validate(HEARTBEAT),
            Err(ProfileError::DuplicateClass(class("extract.light")))
        );
    }

    #[test]
    fn rejects_a_zero_cost_limit() {
        let mut p = profile();
        p.max_task_cost = 0;
        assert_eq!(p.validate(HEARTBEAT), Err(ProfileError::ZeroMaxCost));
    }
}
