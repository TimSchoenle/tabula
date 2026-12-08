//! `ApiSettings` as configuration names it.
#![cfg(feature = "serde")]

use std::num::NonZeroU32;
use std::time::Duration;

use tabula_http::{ApiSettings, InvalidApiSettings, RateSettings};

#[test]
fn reads_a_minimal_section_with_defaults() {
    let settings: ApiSettings =
        serde_json::from_value(serde_json::json!({ "base_url": "https://api.example/v1" }))
            .expect("valid settings");
    assert_eq!(settings, ApiSettings::new("https://api.example/v1"));
    assert_eq!(settings.validate(), Ok(()));
}

#[test]
fn reads_and_writes_every_field() {
    let settings: ApiSettings = serde_json::from_value(serde_json::json!({
        "base_url": "https://api.example",
        "timeout": "10s",
        "max_body_bytes": 1024,
        "max_pages": 5,
        "max_items_per_page": 100,
        "rate": { "per_second": 5, "burst": 10 },
        "retries": { "max": 1, "base": "100ms", "max_delay": "1s" },
        "follow_redirects": true,
        "idempotency_header": null,
    }))
    .expect("valid settings");
    assert_eq!(settings.timeout, Duration::from_secs(10));
    assert_eq!(
        settings.rate,
        Some(RateSettings::new(
            NonZeroU32::new(5).expect("non-zero"),
            NonZeroU32::new(10).expect("non-zero")
        ))
    );
    assert_eq!(settings.idempotency_header, None);
    let written = serde_json::to_value(&settings).expect("serializes");
    assert_eq!(written["retries"]["base"], "100ms");
    let back: ApiSettings = serde_json::from_value(written).expect("round trip");
    assert_eq!(back, settings);
}

#[test]
fn refuses_unknown_keys_and_inconsistent_retries() {
    let unknown = serde_json::from_value::<ApiSettings>(serde_json::json!({
        "base_url": "https://api.example",
        "token": "secret",
    }));
    assert!(unknown.is_err());
    let settings: ApiSettings = serde_json::from_value(serde_json::json!({
        "base_url": "https://api.example",
        "retries": { "base": "10s", "max_delay": "1s" },
    }))
    .expect("parses");
    assert!(matches!(
        settings.validate(),
        Err(InvalidApiSettings::RetryRange { .. })
    ));
}

#[test]
fn webhook_settings_read_endpoints_and_never_write_secrets() {
    use tabula_core::EventKind;
    use tabula_http::webhook::{WebhookSettings, WebhookSettingsError};

    let settings: WebhookSettings = serde_json::from_value(serde_json::json!({
        "endpoints": {
            "crm": {
                "url": "https://crm.example/hooks",
                "secret": "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw",
                "events": ["job.ready", "erasure.completed"],
                "tenant": "acme",
            },
        },
        "retry_base": "1m",
        "concurrency": 2,
    }))
    .expect("reads");
    assert_eq!(settings.policy().retry_base, Duration::from_secs(60));
    assert_eq!(settings.policy().concurrency, 2);
    assert_eq!(settings.policy().max_attempts, 8, "the default");
    let endpoints = settings.endpoints().expect("endpoints");
    assert_eq!(endpoints.len(), 1);
    assert_eq!(endpoints[0].id.as_str(), "crm");
    assert!(endpoints[0].events.contains(&EventKind::ErasureCompleted));
    assert_eq!(
        endpoints[0]
            .tenant
            .as_ref()
            .map(tabula_core::TenantId::as_str),
        Some("acme")
    );
    let written = serde_json::to_string(&settings).expect("writes");
    assert!(!written.contains("whsec_"), "{written}");
    assert!(
        written.contains("https://crm.example/hooks"),
        "the URL is written whole"
    );
    let shown = format!("{settings:?}");
    assert!(shown.contains("https://crm.example/…"), "{shown}");
    assert!(!shown.contains("/hooks"), "{shown}");

    let bad: WebhookSettings = serde_json::from_value(serde_json::json!({
        "endpoints": { "crm": { "url": "https://crm.example", "secret": "whsec_c2hvcnQ=" } },
    }))
    .expect("reads");
    assert!(matches!(
        bad.endpoints(),
        Err(WebhookSettingsError::Secret { endpoint, .. }) if endpoint == "crm"
    ));
}
