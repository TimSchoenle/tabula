//! The store's settings: the rules `validate` holds them to, and how configuration reads them.

use std::time::Duration;

use tabula_store_pg::{InvalidPgStoreConfig, PgStoreConfig};

#[test]
fn the_defaults_pass_and_an_inverted_retry_range_does_not() {
    assert_eq!(PgStoreConfig::default().validate(), Ok(()));
    let config = {
        let mut v = PgStoreConfig::default();
        v.retry_base = Duration::from_mins(10);
        v
    };
    assert_eq!(
        config.validate(),
        Err(InvalidPgStoreConfig::RetryRange {
            base: Duration::from_mins(10),
            max: Duration::from_mins(5),
        })
    );
    let config = {
        let mut v = PgStoreConfig::default();
        v.max_defer = Duration::ZERO;
        v
    };
    assert_eq!(
        config.validate(),
        Err(InvalidPgStoreConfig::Zero("max_defer"))
    );
}

#[cfg(feature = "serde")]
#[test]
fn every_key_defaults() {
    let read: PgStoreConfig = serde_json::from_str("{}").expect("reads");
    assert_eq!(read, PgStoreConfig::default());
    let read: PgStoreConfig =
        serde_json::from_str(r#"{"retry_max":"1m","max_in_flight_per_job":2}"#).expect("reads");
    assert_eq!(read.retry_max, Duration::from_mins(1));
    assert_eq!(read.max_in_flight_per_job.get(), 2);
    assert_eq!(
        serde_json::to_value(PgStoreConfig::default()).expect("writes")["max_defer"],
        "7d"
    );
}
