//! Identifiers used across the engine.

use std::fmt;

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Identifies a job. UUID v7, so ids sort by creation time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct JobId(Uuid);

/// Identifies a task. UUID v7, so ids sort by creation time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct TaskId(Uuid);

/// Fencing token for one claim of a task. A new id is issued on every claim, so a stale holder
/// cannot write once another claim has replaced its lease, even when both share a worker id.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LeaseId(Uuid);

/// Identifies an artifact. A sealed volume's ciphertext is bound to it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct ArtifactId(Uuid);

impl ArtifactId {
    /// Generates a fresh id.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Wraps an existing UUID.
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for ArtifactId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for ArtifactId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl LeaseId {
    /// Generates a fresh lease id.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Wraps an existing UUID.
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for LeaseId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for LeaseId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl JobId {
    /// Generates a fresh id.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Wraps an existing UUID.
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl TaskId {
    /// Generates a fresh id.
    #[must_use]
    pub fn new() -> Self {
        Self(Uuid::now_v7())
    }

    /// Wraps an existing UUID.
    #[must_use]
    pub const fn from_uuid(uuid: Uuid) -> Self {
        Self(uuid)
    }

    /// Returns the underlying UUID.
    #[must_use]
    pub const fn as_uuid(&self) -> Uuid {
        self.0
    }
}

impl Default for JobId {
    fn default() -> Self {
        Self::new()
    }
}

impl Default for TaskId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for JobId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt(f)
    }
}

/// Error returned when a text identifier is empty or too long.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("{what} must be 1 to {max} characters and not blank")]
#[non_exhaustive]
pub struct InvalidText {
    /// The name of the rejected type.
    pub what: &'static str,
    /// The longest accepted length.
    pub max: usize,
}

/// Maximum length of a [`SubjectRef`] or [`WorkerId`].
const MAX_TEXT_LEN: usize = 256;

pub(crate) fn validate_text(what: &'static str, value: &str) -> Result<(), InvalidText> {
    if value.trim().is_empty() || value.len() > MAX_TEXT_LEN {
        return Err(InvalidText {
            what,
            max: MAX_TEXT_LEN,
        });
    }
    Ok(())
}

/// Maximum length of a [`TenantId`].
const MAX_TENANT_LEN: usize = 64;

/// The tenant a data subject belongs to. Every subject, and so every job, restriction and
/// ticket, is scoped to one; a single-tenant host uses [`TenantId::default`] throughout.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct TenantId(String);

/// A tenant id that is not 1 to 64 characters of `a-z`, `0-9`, `.`, `_` and `-`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a tenant id is 1 to {MAX_TENANT_LEN} characters of a-z, 0-9, '.', '_' and '-'")]
pub struct InvalidTenantId;

impl TenantId {
    /// The tenant of a single-tenant host, and of a job without a subject.
    pub const DEFAULT: &'static str = "default";

    /// Validates and wraps a tenant id.
    ///
    /// # Errors
    /// [`InvalidTenantId`] unless `value` is 1 to 64 characters of `a-z`, `0-9`, `.`, `_` and
    /// `-`.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidTenantId> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= MAX_TENANT_LEN
            && value
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b));
        if valid {
            Ok(Self(value))
        } else {
            Err(InvalidTenantId)
        }
    }

    /// Returns the tenant id as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for TenantId {
    fn default() -> Self {
        Self(Self::DEFAULT.to_owned())
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for TenantId {
    type Error = InvalidTenantId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<TenantId> for String {
    fn from(value: TenantId) -> Self {
        value.0
    }
}

/// A reference to the data subject: its tenant and an id opaque to the engine.
///
/// Two subjects are the same only if both parts are, so nothing keyed by subject can reach
/// across tenants.
///
/// Serialized as `{"tenant": "...", "id": "..."}`; a missing `tenant` reads as the default one.
/// `Debug` shows the tenant only: the id is personal data.
#[derive(Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "SubjectRepr", into = "SubjectRepr")]
pub struct SubjectRef {
    tenant: TenantId,
    id: String,
}

#[derive(Serialize, Deserialize)]
struct SubjectRepr {
    #[serde(default)]
    tenant: TenantId,
    id: String,
}

impl std::fmt::Debug for SubjectRef {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SubjectRef")
            .field("tenant", &self.tenant)
            .field("id", &"<redacted>")
            .finish()
    }
}

impl SubjectRef {
    /// A subject of the default tenant.
    ///
    /// # Errors
    /// Returns [`InvalidText`] if the id is blank or longer than 256 bytes.
    pub fn new(id: impl Into<String>) -> Result<Self, InvalidText> {
        Self::in_tenant(TenantId::default(), id)
    }

    /// A subject of `tenant`.
    ///
    /// # Errors
    /// Returns [`InvalidText`] if the id is blank or longer than 256 bytes.
    pub fn in_tenant(tenant: TenantId, id: impl Into<String>) -> Result<Self, InvalidText> {
        let id = id.into();
        validate_text("SubjectRef", &id)?;
        Ok(Self { tenant, id })
    }

    /// The tenant the subject belongs to.
    #[must_use]
    pub const fn tenant(&self) -> &TenantId {
        &self.tenant
    }

    /// The subject's id within its tenant.
    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }
}

impl TryFrom<SubjectRepr> for SubjectRef {
    type Error = InvalidText;

    fn try_from(value: SubjectRepr) -> Result<Self, Self::Error> {
        Self::in_tenant(value.tenant, value.id)
    }
}

impl From<SubjectRef> for SubjectRepr {
    fn from(value: SubjectRef) -> Self {
        Self {
            tenant: value.tenant,
            id: value.id,
        }
    }
}

/// Identifies a worker, for lease ownership.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct WorkerId(String);

impl WorkerId {
    /// Validates and wraps a worker id.
    ///
    /// # Errors
    /// Returns [`InvalidText`] if the value is blank or longer than 256 bytes.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidText> {
        let value = value.into();
        validate_text("WorkerId", &value)?;
        Ok(Self(value))
    }

    /// Returns the worker id as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for WorkerId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for WorkerId {
    type Error = InvalidText;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<WorkerId> for String {
    fn from(value: WorkerId) -> Self {
        value.0
    }
}

/// Error returned for a section name outside the allowed set.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid section name {0:?}: expected 1 to 64 characters of [a-z0-9_-], not a device name")]
#[non_exhaustive]
pub struct InvalidSectionName(pub String);

/// The stable name of a section. It goes into blob keys and metric labels, so it is restricted
/// to a small character set that is safe in both.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct SectionName(String);

impl SectionName {
    /// Maximum length in bytes.
    pub const MAX_LEN: usize = 64;

    /// Validates a section name.
    ///
    /// # Errors
    /// Returns [`InvalidSectionName`] if the name is empty, longer than 64 bytes, contains a
    /// character outside `[a-z0-9_-]`, or is a Windows device name (`con`, `com1`, ...) that no
    /// blob key segment may carry.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidSectionName> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= Self::MAX_LEN
            && value
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
            && !crate::blob::is_windows_device(&value);
        if valid {
            Ok(Self(value))
        } else {
            Err(InvalidSectionName(value))
        }
    }

    /// Returns the section name.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for SectionName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for SectionName {
    type Error = InvalidSectionName;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<SectionName> for String {
    fn from(value: SectionName) -> Self {
        value.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tenant_ids_are_short_lowercase_names() {
        for good in ["default", "acme", "eu-west.acme_2", &"a".repeat(64)] {
            assert!(TenantId::new(good).is_ok(), "{good}");
        }
        for bad in ["", "Acme", "a b", "a:b", "ä", &"a".repeat(65)] {
            assert_eq!(TenantId::new(bad), Err(InvalidTenantId), "{bad}");
        }
    }

    #[test]
    fn a_subject_is_its_tenant_and_id() {
        let acme = TenantId::new("acme").expect("tenant");
        let in_acme = SubjectRef::in_tenant(acme.clone(), "user-1").expect("subject");
        let in_default = SubjectRef::new("user-1").expect("subject");
        assert_ne!(in_acme, in_default);
        assert_eq!(in_acme.tenant(), &acme);
        assert_eq!(in_default.tenant().as_str(), TenantId::DEFAULT);
        assert_eq!(in_acme.id(), in_default.id());
    }

    #[test]
    fn subjects_serialize_with_their_tenant() {
        let subject =
            SubjectRef::in_tenant(TenantId::new("acme").expect("tenant"), "u").expect("subject");
        let json = serde_json::to_value(&subject).expect("serialize");
        assert_eq!(json, serde_json::json!({ "tenant": "acme", "id": "u" }));
        assert_eq!(
            serde_json::from_value::<SubjectRef>(json).expect("deserialize"),
            subject
        );
        let defaulted: SubjectRef =
            serde_json::from_value(serde_json::json!({ "id": "u" })).expect("deserialize");
        assert_eq!(defaulted, SubjectRef::new("u").expect("subject"));
        for bad in [
            serde_json::json!({ "tenant": "Acme", "id": "u" }),
            serde_json::json!({ "id": " " }),
        ] {
            assert!(serde_json::from_value::<SubjectRef>(bad).is_err());
        }
    }
}
