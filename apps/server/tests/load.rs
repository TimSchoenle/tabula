//! The configuration through terrace-config's real layers, in a sandbox.

use std::time::Duration;

use tabula_core::GonePolicy;
use tabula_server_app::{BuildError, Config, LOG_FORMAT_VAR, LOG_LEVEL_VAR, LogFormat, loader};
use terrace_config::testing::Harness;

// The filesystem root is filled in per test: it needs a real path.
const TOML: &str = r#"
[tasks]
lease = "45s"

[auth]
issuer = "https://kubernetes.default.svc.cluster.local"

[workers."system:serviceaccount:crm:crm"]
sections = ["crm_contacts", "crm_notes"]

[workers."system:serviceaccount:billing:billing"]
sections = ["invoices"]
tenants = ["acme"]

[blobs.main]
backend = "filesystem"

[keys]
current = "k1"

[archive]
prefix = "export"
volume_max_bytes = 1073741824

[terms]
ttl = "7d"
max_downloads = 3

[engine]
gone = "skip_exports"

[engine.profile]
classes = ["light", "heavy"]
concurrency = 4
max_task_cost = 8
lease = "30s"

[engine.runtime]
light_class = "light"
heavy_class = "heavy"
heavy_cost = 8

[sweeper]
interval = "5m"
orphan_grace = "2h"
"#;

const DATABASE_URL: &str = "postgres://tabula:secret@localhost/tabula";
const KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

fn toml(root: &std::path::Path, extra: &str) -> String {
    let toml = TOML.replace(
        r#"backend = "filesystem""#,
        &format!(
            "backend = \"filesystem\"\nroot = {:?}",
            root.display().to_string()
        ),
    );
    format!("{toml}\n{extra}")
}

fn load(extra: &str) -> Result<tabula_server_app::Built, BuildError> {
    let root = tempfile::tempdir().expect("temp dir");
    Harness::over(loader()).run(|jail| {
        jail.config(toml(root.path(), extra))?;
        jail.secret("database_url", DATABASE_URL)?;
        jail.secret_key("keys.keys.k1", KEY)?;
        jail.secret_key("tasks.lease_token_key", KEY)?;
        let config: Config = jail.load()?;
        Ok(config.build())
    })
}

#[test]
fn loads_a_server_without_the_request_api() {
    let built = load("").expect("valid");
    assert_eq!(built.tasks.lease, Duration::from_secs(45));
    assert_eq!(built.tasks_listen.port(), 50051);
    assert_eq!(built.engine.gone, GonePolicy::SkipExports);
    assert_eq!(built.engine.refresh, Duration::from_secs(30));
    assert!(built.requests.is_none());
    assert!(built.ledger.is_none());
    assert!(built.metrics_listen.is_none());
    assert!(built.migrate);
}

#[test]
fn serves_metrics_when_configured() {
    let built = load("[metrics]\n").expect("valid");
    assert_eq!(built.metrics_listen.map(|a| a.port()), Some(9090));
    let refused = load("[metrics]\nlisten = \"nowhere\"\n");
    assert!(refused.is_err());
}

#[test]
fn loads_the_request_api_for_listed_hosts() {
    let built = load(
        r#"
[requests]
singleton_class = "light"
[requests.hosts."system:serviceaccount:shop:backend"]
tenants = ["acme"]
"#,
    )
    .expect("valid");
    let requests = built.requests.expect("served");
    assert_eq!(requests.listen.port(), 8080);
    assert_eq!(requests.hosts.len(), 1);
}

#[test]
fn refuses_what_cannot_run() {
    // Each case edits one line of the base file, or adds lines to it.
    let cases = [
        // The engine may not claim a remote section's work.
        (
            r#"classes = ["light", "heavy"]"#,
            r#"classes = ["light", "heavy", "svc.crm_contacts"]"#,
            "engine.profile",
        ),
        // A request API whose jobs no engine class would plan.
        (
            "[engine]\n",
            "[requests]\nsingleton_class = \"other\"\n[requests.hosts.h]\n\n[engine]\n",
            "requests.singleton_class",
        ),
        // A claim that may wait out its own lease.
        (
            r#"lease = "45s""#,
            "lease = \"45s\"\nmax_wait = \"1m\"",
            "tasks.max_wait",
        ),
    ];
    for (from, to, key) in cases {
        let root = tempfile::tempdir().expect("temp dir");
        let base = toml(root.path(), "");
        assert!(base.contains(from), "{key}: the base file changed");
        let edited = base.replacen(from, to, 1);
        let result = Harness::over(loader()).run(|jail| {
            jail.config(edited.clone())?;
            jail.secret("database_url", DATABASE_URL)?;
            jail.secret_key("keys.keys.k1", KEY)?;
            jail.secret_key("tasks.lease_token_key", KEY)?;
            let config: Config = jail.load()?;
            Ok(config.build())
        });
        let err = result.err().unwrap_or_else(|| panic!("{key} accepted"));
        assert!(err.to_string().starts_with(key), "{key}: {err}");
    }
}

#[test]
fn refuses_a_short_lease_token_key() {
    let root = tempfile::tempdir().expect("temp dir");
    let err = Harness::over(loader())
        .run(|jail| {
            jail.config(toml(root.path(), ""))?;
            jail.secret("database_url", DATABASE_URL)?;
            jail.secret_key("keys.keys.k1", KEY)?;
            jail.secret_key("tasks.lease_token_key", "c2hvcnQ=")?;
            let config: Config = jail.load()?;
            Ok(config.build())
        })
        .expect_err("refused");
    let message = err.to_string();
    assert!(message.starts_with("tasks.lease_token_key"), "{message}");
    assert!(!message.contains("c2hvcnQ"), "the key is not repeated");
}

#[test]
fn reads_the_log_settings() {
    let root = tempfile::tempdir().expect("temp dir");
    let read = |extra: &str| {
        Harness::over(loader()).run(|jail| {
            jail.config(toml(root.path(), extra))?;
            jail.secret("database_url", DATABASE_URL)?;
            jail.secret_key("keys.keys.k1", KEY)?;
            jail.secret_key("tasks.lease_token_key", KEY)?;
            let config: Config = jail.load()?;
            Ok(config.telemetry)
        })
    };
    let defaults = read("");
    assert_eq!(defaults.log_level, "info");
    assert_eq!(defaults.log_format, LogFormat::Json);
    let set =
        read("[telemetry]\nlog_level = \"warn,tabula_server=debug\"\nlog_format = \"plain\"\n");
    assert_eq!(set.log_level, "warn,tabula_server=debug");
    assert_eq!(set.log_format, LogFormat::Plain);
}

/// The bootstrap logger reads these two variables itself, before anything is loaded; they must
/// be the names the loader derives for the keys.
#[test]
fn the_bootstrap_log_variables_are_the_loaders() {
    let contract: serde_json::Value =
        serde_json::from_str(include_str!("../docs/config.contract.json"))
            .expect("the committed contract parses");
    let env = |path: &str| {
        contract["schema"]["keys"]
            .as_array()
            .expect("keys")
            .iter()
            .find(|key| key["path"] == path)
            .and_then(|key| key["env"].as_str())
            .map(str::to_owned)
    };
    assert_eq!(env("telemetry.log_level").as_deref(), Some(LOG_LEVEL_VAR));
    assert_eq!(env("telemetry.log_format").as_deref(), Some(LOG_FORMAT_VAR));
}
