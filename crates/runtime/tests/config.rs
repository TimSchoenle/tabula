//! The runtime's settings: the rules `validate` holds them to, and how configuration reads them.

use std::num::NonZeroU32;
use std::time::Duration;

use tabula_core::{TaskClass, WorkerProfile};
use tabula_runtime::{
    InvalidRuntimeConfig, InvalidSweeperConfig, MIN_ORPHAN_GRACE, RuntimeConfig, SweeperConfig,
};

fn class(name: &str) -> TaskClass {
    TaskClass::new(name).expect("valid class")
}

fn profile(lease: Duration) -> WorkerProfile {
    WorkerProfile {
        classes: vec![class("control")],
        concurrency: NonZeroU32::MIN,
        max_task_cost: 1,
        lease,
    }
}

fn runtime() -> RuntimeConfig {
    RuntimeConfig::new(class("light"), class("heavy"), 10_000)
}

#[test]
fn the_defaults_pass_for_a_five_minute_lease() {
    assert_eq!(runtime().validate(&profile(Duration::from_mins(5))), Ok(()));
    let sweeper = SweeperConfig::new(Duration::from_mins(1), MIN_ORPHAN_GRACE);
    assert_eq!(sweeper.validate(), Ok(()));
}

#[test]
fn a_sweep_delay_below_twice_the_lease_plus_the_settle_timeout_is_refused() {
    let lease = Duration::from_mins(10);
    assert_eq!(
        runtime().validate(&profile(lease)),
        Err(InvalidRuntimeConfig::SweepDelay {
            delay: Duration::from_mins(15),
            minimum: Duration::from_secs(1_210),
        })
    );
    let mut longer = runtime();
    longer.blob_sweep_delay = Duration::from_secs(1_210);
    assert_eq!(longer.validate(&profile(lease)), Ok(()));
}

#[test]
fn inverted_or_zero_timings_are_refused() {
    let lease = profile(Duration::from_secs(30));
    let mut config = runtime();
    config.poll_min = Duration::from_secs(10);
    assert_eq!(
        config.validate(&lease),
        Err(InvalidRuntimeConfig::PollRange {
            min: Duration::from_secs(10),
            max: Duration::from_secs(5),
        })
    );
    let mut config = runtime();
    config.reap_interval = Duration::ZERO;
    assert_eq!(
        config.validate(&lease),
        Err(InvalidRuntimeConfig::Zero("reap_interval"))
    );

    let mut sweeper = SweeperConfig::new(Duration::from_mins(1), Duration::from_mins(59));
    assert_eq!(
        sweeper.validate(),
        Err(InvalidSweeperConfig::OrphanGrace(Duration::from_mins(59)))
    );
    sweeper.orphan_grace = MIN_ORPHAN_GRACE;
    sweeper.batch = 0;
    assert_eq!(sweeper.validate(), Err(InvalidSweeperConfig::Zero("batch")));
    sweeper.batch = 1;
    let sweeper = sweeper.with_job_retention(Duration::ZERO);
    assert_eq!(
        sweeper.validate(),
        Err(InvalidSweeperConfig::Zero("job_retention"))
    );
}

#[cfg(feature = "serde")]
#[test]
fn configuration_names_the_required_keys_and_defaults_the_rest() {
    let read: RuntimeConfig = serde_json::from_str(
        r#"{"light_class":"light","heavy_class":"heavy","heavy_cost":10000,"poll_max":"2s"}"#,
    )
    .expect("reads");
    let mut expected = runtime();
    expected.poll_max = Duration::from_secs(2);
    assert_eq!(read, expected);
    let written = serde_json::to_value(&read).expect("writes");
    assert_eq!(written["blob_sweep_delay"], "15m");
    assert_eq!(
        serde_json::from_value::<RuntimeConfig>(written).expect("reads back"),
        read
    );
    assert!(
        serde_json::from_str::<RuntimeConfig>(r#"{"light_class":"light","heavy_class":"heavy"}"#)
            .is_err(),
        "heavy_cost is required"
    );

    let sweeper: SweeperConfig =
        serde_json::from_str(r#"{"interval":"1m","orphan_grace":"1d","batch":8}"#).expect("reads");
    let mut expected = SweeperConfig::new(Duration::from_mins(1), Duration::from_hours(24));
    expected.batch = 8;
    assert_eq!(sweeper, expected);
    assert!(
        serde_json::to_value(sweeper)
            .expect("writes")
            .get("job_retention")
            .is_none(),
        "no retention is left out"
    );
    let retained: SweeperConfig =
        serde_json::from_str(r#"{"interval":"1m","orphan_grace":"1d","job_retention":"90d"}"#)
            .expect("reads");
    assert_eq!(retained.job_retention, Some(Duration::from_hours(90 * 24)));
    let written = serde_json::to_value(retained).expect("writes");
    assert_eq!(written["job_retention"], "90d");
    assert!(
        serde_json::from_str::<SweeperConfig>(r#"{"interval":"1m","orphan_grace":"1d","x":1}"#)
            .is_err(),
        "unknown keys are refused"
    );
}
