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

    use tabula_archive::{
        ArchiveSettings, DeliveryChannel, DeliverySettings, ExportEncoding, KeyRingSettings,
        KeyRingSettingsError, ReportKeySettings, Terms,
    };
    use tabula_core::DeliveryFormat;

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
        assert_eq!(settings.parallel_entries, 1);
        assert_eq!(
            settings.compression_memory,
            tabula_archive::DEFAULT_COMPRESSION_MEMORY
        );
        assert!(settings.clone().into_config(1_024).is_ok());
        assert!(settings.into_config(1_025).is_err(), "below four parts");
        let level: ArchiveSettings = serde_json::from_str(
            r#"{"prefix":"acme","volume_max_bytes":4096,"compression_level":10}"#,
        )
        .expect("reads");
        assert!(level.into_config(1).is_err(), "level above 9");
        let parallel: ArchiveSettings = serde_json::from_str(
            r#"{"prefix":"acme","volume_max_bytes":4096,"parallel_entries":4,"compression_memory":1048576}"#,
        )
        .expect("reads");
        assert!(
            parallel.into_config(1).is_err(),
            "less than 2 MiB per entry"
        );
    }

    #[test]
    fn the_encoding_defaults_to_ndjson_and_reads_csv_and_json() {
        let plain: ArchiveSettings =
            serde_json::from_str(r#"{"prefix":"acme","volume_max_bytes":4096}"#).expect("reads");
        assert_eq!(plain.encoding, ExportEncoding::Ndjson);
        for (name, encoding) in [("csv", ExportEncoding::Csv), ("json", ExportEncoding::Json)] {
            let settings: ArchiveSettings = serde_json::from_str(&format!(
                r#"{{"prefix":"acme","volume_max_bytes":4096,"encoding":"{name}"}}"#
            ))
            .expect("reads");
            assert_eq!(
                settings.into_config(1_024).expect("config").encoding(),
                encoding
            );
        }
        assert!(
            serde_json::from_str::<ArchiveSettings>(
                r#"{"prefix":"acme","volume_max_bytes":4096,"encoding":"xml"}"#,
            )
            .is_err()
        );
    }

    #[test]
    fn the_format_defaults_to_sealed_and_reads_aes_zip() {
        let plain: ArchiveSettings =
            serde_json::from_str(r#"{"prefix":"acme","volume_max_bytes":4096}"#).expect("reads");
        assert_eq!(plain.format, DeliveryFormat::Sealed);
        let aes: ArchiveSettings =
            serde_json::from_str(r#"{"prefix":"acme","volume_max_bytes":4096,"format":"aes_zip"}"#)
                .expect("reads");
        assert_eq!(
            aes.into_config(1_024).expect("config").format(),
            DeliveryFormat::AesZip
        );
        assert!(
            serde_json::from_str::<ArchiveSettings>(
                r#"{"prefix":"acme","volume_max_bytes":4096,"format":"zipcrypto"}"#,
            )
            .is_err()
        );
    }

    #[test]
    fn delivery_reads_a_channel_and_a_redirect_lifetime() {
        let streamed: DeliverySettings = serde_json::from_str("{}").expect("reads");
        assert_eq!(streamed.channel(), DeliveryChannel::HostStream);
        let redirect: DeliverySettings =
            serde_json::from_str(r#"{"channel":"presigned_redirect","redirect_ttl":"2m"}"#)
                .expect("reads");
        assert_eq!(
            redirect.channel(),
            DeliveryChannel::PresignedRedirect {
                ttl: Duration::from_mins(2)
            }
        );
        let default_ttl: DeliverySettings =
            serde_json::from_str(r#"{"channel":"presigned_redirect"}"#).expect("reads");
        assert_eq!(
            default_ttl.channel(),
            DeliveryChannel::PresignedRedirect {
                ttl: tabula_archive::DEFAULT_REDIRECT_TTL
            }
        );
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

    #[test]
    fn a_report_key_reads_its_seed_and_never_writes_it() {
        let settings: ReportKeySettings =
            serde_json::from_str(&format!(r#"{{"id":"audit-2027","seed":"{KEY}"}}"#))
                .expect("reads");
        assert_eq!(
            serde_json::to_string(&settings).expect("writes"),
            r#"{"id":"audit-2027"}"#
        );
        let key = settings.into_key().expect("a usable key");
        assert_eq!(key.id(), "audit-2027");
        let short: ReportKeySettings =
            serde_json::from_str(r#"{"id":"k","seed":"AAAA"}"#).expect("reads");
        assert!(short.into_key().is_err(), "a seed of 3 bytes");
    }
}
