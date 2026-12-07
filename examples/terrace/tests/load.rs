//! The configuration through terrace-config's real layers, in a sandbox.

use std::time::Duration;

use tabula_runtime::InvalidRuntimeConfig;
use tabula_terrace_example::{BuildError, Config, loader};
use terrace_config::testing::Harness;

// The key ring and the filesystem root are filled in per test: both need real paths.
const TOML: &str = r#"
[worker]
classes = ["light", "heavy"]
concurrency = 4
max_task_cost = 8
lease = "30s"

[runtime]
light_class = "light"
heavy_class = "heavy"
heavy_cost = 8

[store]
retry_max = "10m"

[sweeper]
interval = "5m"
orphan_grace = "2h"

[blobs]
backend = "filesystem"

[archive]
prefix = "export"
volume_max_bytes = 1073741824

[terms]
ttl = "7d"
max_downloads = 3

[keys]
current = "k1"
"#;

const DATABASE_URL: &str = "postgres://tabula:secret@localhost/tabula";
const KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

fn harness() -> Harness {
    Harness::over(loader())
}

fn toml(root: &std::path::Path) -> String {
    TOML.replace(
        r#"backend = "filesystem""#,
        &format!(
            "backend = \"filesystem\"\nroot = {:?}",
            root.display().to_string()
        ),
    )
}

#[test]
fn loads_every_section_from_its_layer() {
    let root = tempfile::tempdir().expect("temp dir");
    let built = harness().run(|jail| {
        jail.config(toml(root.path()))?;
        jail.secret("database_url", DATABASE_URL)?;
        jail.secret_key("keys.keys.k1", KEY)?;
        jail.env_key("runtime.poll_max", "20s");
        let config: Config = jail.load()?;
        Ok(config.build().expect("valid"))
    });
    assert_eq!(built.worker.lease, Duration::from_secs(30));
    assert_eq!(built.runtime.poll_max, Duration::from_secs(20));
    assert_eq!(built.store.retry_max, Duration::from_mins(10));
    assert_eq!(built.sweeper.orphan_grace, Duration::from_hours(2));
    assert_eq!(built.terms.max_downloads, 3);
    assert_eq!(built.terms.ttl, Duration::from_hours(7 * 24));
}

#[test]
fn refuses_inconsistent_timings_after_loading() {
    let root = tempfile::tempdir().expect("temp dir");
    let error = harness().run(|jail| {
        jail.config(toml(root.path()))?;
        jail.secret("database_url", DATABASE_URL)?;
        jail.secret_key("keys.keys.k1", KEY)?;
        jail.env_key("runtime.poll_min", "1m");
        jail.env_key("runtime.poll_max", "10s");
        let config: Config = jail.load()?;
        Ok(config.build().expect_err("poll_min above poll_max"))
    });
    assert!(matches!(
        error,
        BuildError::Runtime(InvalidRuntimeConfig::PollRange { .. })
    ));
}

#[test]
fn refuses_a_malformed_duration_while_loading() {
    let root = tempfile::tempdir().expect("temp dir");
    let failed = harness().run(|jail| {
        jail.config(toml(root.path()).replace(r#"lease = "30s""#, r#"lease = "30""#))?;
        jail.secret("database_url", DATABASE_URL)?;
        jail.secret_key("keys.keys.k1", KEY)?;
        Ok(jail.load::<Config>().is_err())
    });
    assert!(failed);
}

#[test]
fn refuses_an_unknown_key_while_loading() {
    let root = tempfile::tempdir().expect("temp dir");
    let failed = harness().run(|jail| {
        jail.config(toml(root.path()).replace("[terms]", "[terms]\nttl_days = 7"))?;
        jail.secret("database_url", DATABASE_URL)?;
        jail.secret_key("keys.keys.k1", KEY)?;
        Ok(jail.load::<Config>().is_err())
    });
    assert!(failed);
}

#[test]
fn refuses_a_lease_too_short_to_heartbeat() {
    let root = tempfile::tempdir().expect("temp dir");
    let error = harness().run(|jail| {
        jail.config(toml(root.path()).replace(r#"lease = "30s""#, r#"lease = "2ns""#))?;
        jail.secret("database_url", DATABASE_URL)?;
        jail.secret_key("keys.keys.k1", KEY)?;
        let config: Config = jail.load()?;
        Ok(config.build().expect_err("no heartbeat fits a 2ns lease"))
    });
    assert!(matches!(
        error,
        BuildError::Worker(tabula_core::ProfileError::LeaseTooShort { .. })
    ));
}
