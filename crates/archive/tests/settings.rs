//! Archive settings, terms and the key ring as configuration names them.

use std::time::Duration;

use tabula_archive::{InvalidTerms, MAX_TTL, Terms};

#[test]
fn terms_hold_to_the_recordable_range() {
    let terms = Terms {
        ttl: Duration::from_hours(24 * 7),
        max_downloads: 5,
    };
    assert_eq!(terms.validate(), Ok(()));
    for (ttl, max_downloads, expected) in [
        (Duration::ZERO, 1, InvalidTerms::Ttl(Duration::ZERO)),
        (
            MAX_TTL + Duration::from_secs(1),
            1,
            InvalidTerms::Ttl(MAX_TTL + Duration::from_secs(1)),
        ),
        (Duration::from_secs(1), 0, InvalidTerms::MaxDownloads(0)),
        (
            Duration::from_secs(1),
            u32::MAX,
            InvalidTerms::MaxDownloads(u32::MAX),
        ),
    ] {
        let terms = Terms { ttl, max_downloads };
        assert_eq!(terms.validate(), Err(expected));
    }
}

#[cfg(feature = "serde")]
mod configured {
    use std::time::Duration;

    use tabula_archive::{ArchiveSettings, KeyRingSettings, KeyRingSettingsError, Terms};

    const KEY: &str = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8=";

    #[test]
    fn terms_read_a_duration() {
        let terms: Terms =
            serde_json::from_str(r#"{"ttl":"7d","max_downloads":5}"#).expect("reads");
        assert_eq!(terms.ttl, Duration::from_hours(24 * 7));
        assert_eq!(
            serde_json::to_string(&terms).expect("writes"),
            r#"{"ttl":"7d","max_downloads":5}"#
        );
    }

    #[test]
    fn archive_settings_check_the_cap_against_the_part_size() {
        let settings: ArchiveSettings =
            serde_json::from_str(r#"{"prefix":"acme","volume_max_bytes":4096}"#).expect("reads");
        assert_eq!(settings.compression_level, 6);
        assert!(settings.clone().into_config(1_024).is_ok());
        assert!(settings.into_config(1_025).is_err(), "below four parts");
        let level: ArchiveSettings = serde_json::from_str(
            r#"{"prefix":"acme","volume_max_bytes":4096,"compression_level":10}"#,
        )
        .expect("reads");
        assert!(level.into_config(1).is_err(), "level above 9");
    }

    #[test]
    fn an_inline_ring_loads_and_never_writes_its_keys() {
        let settings: KeyRingSettings = serde_json::from_value(serde_json::json!({
            "current": "2026",
            "keys": { "2026": KEY },
        }))
        .expect("reads");
        assert!(settings.dir().expect("one source").is_none());
        settings.load().expect("a usable ring");
        let written = serde_json::to_string(&settings).expect("writes");
        assert!(!written.contains(KEY), "{written}");
    }

    #[test]
    fn a_ring_names_exactly_one_source() {
        let neither = KeyRingSettings::default();
        assert!(matches!(neither.load(), Err(KeyRingSettingsError::Source)));
        let both: KeyRingSettings = serde_json::from_value(serde_json::json!({
            "dir": "/etc/tabula/keys",
            "current": "2026",
            "keys": { "2026": KEY },
        }))
        .expect("reads");
        assert!(matches!(both.load(), Err(KeyRingSettingsError::Source)));
        let no_current: KeyRingSettings =
            serde_json::from_value(serde_json::json!({ "keys": { "2026": KEY } })).expect("reads");
        assert!(matches!(
            no_current.load(),
            Err(KeyRingSettingsError::NoCurrent)
        ));
    }

    #[test]
    fn a_directory_ring_loads_through_the_key_directory() {
        let dir = std::env::temp_dir().join(format!("tabula-ring-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        std::fs::write(dir.join("2026"), KEY).expect("key");
        std::fs::write(dir.join("current"), "2026").expect("current");
        let settings: KeyRingSettings =
            serde_json::from_value(serde_json::json!({ "dir": dir })).expect("reads");
        assert_eq!(
            settings
                .dir()
                .expect("one source")
                .map(|d| d.path().to_owned()),
            Some(dir.clone())
        );
        settings.load().expect("a usable ring");
        std::fs::remove_dir_all(&dir).expect("cleanup");
    }
}
