//! The identifier and name types every host value passes through on its way into a key, a
//! label or a query: `TenantId`, `SubjectRef`, `WorkerId`, `SectionName`, `TaskClass` and
//! `BlobKey`.
//!
//! # Oracle
//!
//! An independent reading of each type's documented rule decides whether a value is accepted.
//! The constructor must agree, an accepted value must read back unchanged, and its JSON form
//! must deserialize to the same value, which the deserializer must also refuse exactly when the
//! constructor does. A blob key the rule accepts can never name a parent directory, an absolute
//! path or a hidden file.
//!
//! # Input
//!
//! One directive per line, `kind:=value`, the value unescaped (see [`crate::support`]):
//!
//! - `t` a tenant id, `s` a subject id in the default tenant, `w` a worker id, `n` a section
//!   name, `c` a task class, `k` a blob key;
//! - `u` a subject as `tenant|id`, checked through `SubjectRef::in_tenant` and its JSON form;
//! - `j` raw JSON for a `SubjectRef`. Duplicate members are the JSON parser's business, so for
//!   these only the weaker claim is checked: what deserializes is valid and round-trips.

use serde_json::Value;
use tabula_core::{BlobKey, SectionName, SubjectRef, TaskClass, TenantId, WorkerId};

use crate::support::directives;

/// Runs one input. Panics on a finding.
///
/// # Panics
/// When a type disagrees with the model.
pub fn check(data: &str) {
    for directive in directives(data) {
        let value = directive.text();
        match directive.kind {
            "t" => tenant(&value),
            "s" => subject(TenantId::DEFAULT, &value),
            "u" => {
                let (tenant, id) = value.split_once('|').unwrap_or((TenantId::DEFAULT, &value));
                subject(tenant, id);
            }
            "j" => subject_json(&value),
            "w" => worker(&value),
            "n" => section(&value),
            "c" => class(&value),
            "k" => blob_key(&value),
            _ => {}
        }
    }
}

fn charset(value: &str, extra: &[u8]) -> bool {
    value
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || extra.contains(&b))
}

/// Free text: 1 to 256 bytes, not all whitespace.
fn text_ok(value: &str) -> bool {
    value.chars().any(|c| !c.is_whitespace()) && value.len() <= 256
}

fn tenant_ok(value: &str) -> bool {
    (1..=64).contains(&value.len()) && charset(value, b"._-")
}

fn device(stem: &str) -> bool {
    matches!(stem, "con" | "prn" | "aux" | "nul")
        || ((stem.starts_with("com") || stem.starts_with("lpt"))
            && stem.len() == 4
            && stem.as_bytes()[3].is_ascii_digit())
}

/// Checks that `value` round-trips through JSON as a string-backed type.
fn json_string<T>(value: &str, accepted: bool, parsed: Option<&T>)
where
    T: serde::Serialize + serde::de::DeserializeOwned + PartialEq + std::fmt::Debug,
{
    let json = Value::String(value.to_owned());
    let back: Result<T, _> = serde_json::from_value(json.clone());
    assert_eq!(back.is_ok(), accepted, "deserializing {value:?}");
    if let (Ok(back), Some(parsed)) = (back, parsed) {
        assert_eq!(
            &back, parsed,
            "{value:?} deserializes to what the constructor built"
        );
        assert_eq!(
            serde_json::to_value(parsed).ok(),
            Some(json),
            "{value:?} serializes back"
        );
    }
}

fn tenant(value: &str) {
    let expected = tenant_ok(value);
    let parsed = TenantId::new(value);
    assert_eq!(parsed.is_ok(), expected, "TenantId::new({value:?})");
    if let Ok(parsed) = &parsed {
        assert_eq!(parsed.as_str(), value);
    }
    json_string(value, expected, parsed.as_ref().ok());
}

fn subject(tenant: &str, id: &str) {
    let expected = tenant_ok(tenant) && text_ok(id);
    let parsed = TenantId::new(tenant)
        .ok()
        .and_then(|t| SubjectRef::in_tenant(t, id).ok());
    assert_eq!(parsed.is_some(), expected, "SubjectRef({tenant:?}, {id:?})");
    if tenant == TenantId::DEFAULT {
        assert_eq!(SubjectRef::new(id).ok(), parsed, "SubjectRef::new({id:?})");
    }
    if let Some(parsed) = &parsed {
        assert_eq!((parsed.tenant().as_str(), parsed.id()), (tenant, id));
    }
    // The JSON form, with the tenant spelled out and, for the default, left out.
    let mut forms = vec![serde_json::json!({ "tenant": tenant, "id": id })];
    if tenant == TenantId::DEFAULT {
        forms.push(serde_json::json!({ "id": id }));
    }
    for json in forms {
        let back: Result<SubjectRef, _> = serde_json::from_value(json.clone());
        assert_eq!(back.is_ok(), expected, "deserializing {json}");
        if let (Ok(back), Some(parsed)) = (back, &parsed) {
            assert_eq!(
                &back, parsed,
                "{json} deserializes to the constructed subject"
            );
        }
    }
    if let Some(parsed) = &parsed {
        assert_eq!(
            serde_json::to_value(parsed).ok(),
            Some(serde_json::json!({ "tenant": tenant, "id": id })),
            "a subject serializes with its tenant"
        );
    }
}

fn subject_json(raw: &str) {
    let Ok(back) = serde_json::from_str::<SubjectRef>(raw) else {
        return;
    };
    assert!(
        tenant_ok(back.tenant().as_str()) && text_ok(back.id()),
        "{raw:?} deserialized to an invalid subject"
    );
    let again: SubjectRef = serde_json::to_value(&back)
        .and_then(serde_json::from_value)
        .expect("a deserialized subject round-trips");
    assert_eq!(again, back);
}

fn worker(value: &str) {
    let expected = text_ok(value);
    let parsed = WorkerId::new(value);
    assert_eq!(parsed.is_ok(), expected, "WorkerId::new({value:?})");
    json_string(value, expected, parsed.as_ref().ok());
}

fn section(value: &str) {
    let expected = (1..=64).contains(&value.len()) && charset(value, b"_-") && !device(value);
    let parsed = SectionName::new(value);
    assert_eq!(parsed.is_ok(), expected, "SectionName::new({value:?})");
    json_string(value, expected, parsed.as_ref().ok());
}

fn class(value: &str) {
    let expected = (1..=64).contains(&value.len())
        && value
            .split('.')
            .all(|segment| !segment.is_empty() && charset(segment, b"_"));
    let parsed = TaskClass::new(value);
    assert_eq!(parsed.is_ok(), expected, "TaskClass::new({value:?})");
    json_string(value, expected, parsed.as_ref().ok());
}

fn segment_ok(segment: &str) -> bool {
    let stem = segment.split('.').next().unwrap_or_default();
    (1..=128).contains(&segment.len())
        && charset(segment, b"._-")
        && !segment.starts_with('.')
        && !segment.ends_with('.')
        && !device(stem)
}

fn blob_key(value: &str) {
    let expected = (1..=1024).contains(&value.len()) && value.split('/').all(segment_ok);
    let parsed = BlobKey::new(value);
    assert_eq!(parsed.is_ok(), expected, "BlobKey::new({value:?})");
    if parsed.is_ok() {
        // What the rule is for: a key stays inside the store's root.
        assert!(!value.starts_with('/'), "absolute key {value:?}");
        assert!(
            value
                .split('/')
                .all(|s| s != ".." && s != "." && !s.starts_with('.')),
            "key {value:?} names a parent, the current or a hidden entry"
        );
        assert!(!value.contains('\\'), "key {value:?} holds a backslash");
    }
    json_string(value, expected, parsed.as_ref().ok());
}
