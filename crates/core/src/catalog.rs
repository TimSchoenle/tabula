//! The persisted section registry: the sections remote services serve, as they registered them.
//!
//! In server mode the sections are not compiled into the process: each service describes its
//! sections at startup ([`SectionCatalog::register`]), and the server plans jobs from the
//! catalog. A section is owned by the credential that first registered it; its version only
//! rises, and a change to how its data is exported or erased needs a new version, so a job
//! planned under one policy is never run under another. A section that stops claiming its work
//! is marked gone ([`SectionCatalog::mark_gone`]), and what then happens to its tasks is the
//! server's [`GonePolicy`].

use std::fmt;
use std::time::Duration;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::model::TaskClass;
use crate::namespace::Namespace;
use crate::section::{ErasePolicy, ExportPolicy, SectionInfo};
use crate::store::StoreError;

/// The prefix of a remote section's task class: section `orders` is claimed as `svc.orders`.
pub const REMOTE_CLASS_PREFIX: &str = "svc.";

/// Longest section name, so `svc.<name>` stays within [`TaskClass::MAX_LEN`].
pub const MAX_SECTION_NAME_LEN: usize = TaskClass::MAX_LEN - REMOTE_CLASS_PREFIX.len();

/// A task API protocol version, as a worker reports it at registration.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Protocol {
    /// Raised by a change old workers cannot speak.
    pub major: u32,
    /// Raised by a change old workers can ignore.
    pub minor: u32,
}

impl Protocol {
    /// A version.
    #[must_use]
    pub const fn new(major: u32, minor: u32) -> Self {
        Self { major, minor }
    }

    /// Whether a server speaking `self` accepts a worker speaking `worker`: the same major
    /// version, at the server's minor version or the one before. A worker newer than the server
    /// is refused too, since it may rely on what the server does not do yet.
    #[must_use]
    pub const fn accepts(self, worker: Self) -> bool {
        worker.major == self.major
            && (worker.minor == self.minor || worker.minor.saturating_add(1) == self.minor)
    }
}

impl fmt::Display for Protocol {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}.{}", self.major, self.minor)
    }
}

/// A section name that is not 1 to [`MAX_SECTION_NAME_LEN`] characters of `a-z`, `0-9` and `_`.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a remote section name is 1 to {MAX_SECTION_NAME_LEN} characters of a-z, 0-9 and '_'")]
pub struct InvalidSectionName;

/// How a service describes one section.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[non_exhaustive]
pub struct SectionSpec {
    /// Unique across the deployment.
    pub name: String,
    /// Raised by the service when a policy changes incompatibly.
    pub version: u32,
    /// What the section holds and why, for the subject's report.
    pub info: SectionInfo,
    /// Whether its rows go into an export.
    pub export_policy: ExportPolicy,
    /// Whether and how its rows are erased.
    pub erase_policy: ErasePolicy,
    /// Whether the service erases the rows itself (erase and verify tasks).
    pub erasable: bool,
    /// Sections whose erasure must finish before this one's starts.
    pub erase_after: Vec<String>,
    /// The namespace of the identifier the section keys its data by.
    pub namespace: Option<Namespace>,
    /// A JSON Schema every exported row must match.
    pub row_schema: Option<String>,
    /// The longest one call of the section may take.
    #[serde(with = "millis", default)]
    pub timeout: Option<Duration>,
}

impl SectionSpec {
    /// A spec at `version` that exports nothing and is not erased by the service; set the
    /// fields to describe more.
    ///
    /// # Errors
    /// [`InvalidSectionName`] for a name that cannot be a task class segment.
    pub fn new(
        name: impl Into<String>,
        version: u32,
        info: SectionInfo,
        export_policy: ExportPolicy,
        erase_policy: ErasePolicy,
    ) -> Result<Self, InvalidSectionName> {
        let name = name.into();
        check_name(&name)?;
        Ok(Self {
            name,
            version,
            info,
            export_policy,
            erase_policy,
            erasable: false,
            erase_after: Vec::new(),
            namespace: None,
            row_schema: None,
            timeout: None,
        })
    }

    /// The task class the section's tasks are claimed under, `svc.<name>`.
    ///
    /// # Errors
    /// [`InvalidSectionName`] when the name was changed to one that is not a class segment.
    pub fn class(&self) -> Result<TaskClass, InvalidSectionName> {
        check_name(&self.name)?;
        TaskClass::new(format!("{REMOTE_CLASS_PREFIX}{}", self.name))
            .map_err(|_| InvalidSectionName)
    }

    /// Whether `next`, at the same version, changes nothing a planned job relies on: the
    /// policies, whether the service erases, the erase order and the namespace. The
    /// description, row schema and timeout may change freely.
    #[must_use]
    pub fn compatible_with(&self, next: &Self) -> bool {
        self.export_policy == next.export_policy
            && self.erase_policy == next.erase_policy
            && self.erasable == next.erasable
            && self.erase_after == next.erase_after
            && self.namespace == next.namespace
    }
}

fn check_name(name: &str) -> Result<(), InvalidSectionName> {
    let valid = !name.is_empty()
        && name.len() <= MAX_SECTION_NAME_LEN
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_');
    if valid {
        Ok(())
    } else {
        Err(InvalidSectionName)
    }
}

mod millis {
    use std::time::Duration;

    use serde::{Deserialize as _, Deserializer, Serializer};

    #[expect(
        clippy::ref_option,
        reason = "serde's `with` passes the field by reference"
    )]
    pub(super) fn serialize<S: Serializer>(
        value: &Option<Duration>,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        match value {
            Some(d) => serializer.serialize_some(&u64::try_from(d.as_millis()).unwrap_or(u64::MAX)),
            None => serializer.serialize_none(),
        }
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Duration>, D::Error> {
        Ok(Option::<u64>::deserialize(deserializer)?.map(Duration::from_millis))
    }
}

/// A registration, as the server hands it to the catalog after checking the caller's scope.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Registration {
    /// The section.
    pub spec: SectionSpec,
    /// The credential registering it, such as `system:serviceaccount:billing:billing`.
    pub owner: String,
    /// The protocol version the service speaks.
    pub protocol: Protocol,
    /// The SDK and its version, recorded, not interpreted.
    pub sdk: String,
}

impl Registration {
    /// A registration of `spec` by `owner`.
    pub fn new(
        spec: SectionSpec,
        owner: impl Into<String>,
        protocol: Protocol,
        sdk: impl Into<String>,
    ) -> Self {
        Self {
            spec,
            owner: owner.into(),
            protocol,
            sdk: sdk.into(),
        }
    }
}

/// A registered section.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CatalogEntry {
    /// As last registered.
    pub spec: SectionSpec,
    /// The credential that owns it.
    pub owner: String,
    /// The protocol version of its last registration.
    pub protocol: Protocol,
    /// The SDK of its last registration.
    pub sdk: String,
    /// When it was first registered.
    pub registered_at: OffsetDateTime,
    /// When it last registered or claimed.
    pub last_seen: OffsetDateTime,
    /// When it was marked gone; `None` while it is live.
    pub gone_at: Option<OffsetDateTime>,
}

impl CatalogEntry {
    /// A new entry for `registration`, first seen `now`.
    #[must_use]
    pub fn new(registration: Registration, now: OffsetDateTime) -> Self {
        Self {
            spec: registration.spec,
            owner: registration.owner,
            protocol: registration.protocol,
            sdk: registration.sdk,
            registered_at: now,
            last_seen: now,
            gone_at: None,
        }
    }

    /// Whether the section is live.
    #[must_use]
    pub const fn is_live(&self) -> bool {
        self.gone_at.is_none()
    }
}

/// Why a registration was refused. Nothing was written.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RegisterRefusal {
    /// Another credential owns the section.
    #[error("the section is owned by another credential")]
    OtherOwner,
    /// The section is registered at a higher version.
    #[error("the section is registered at version {current}")]
    OlderVersion {
        /// The registered version.
        current: u32,
    },
    /// The policies changed without a new version.
    #[error("the section's policies changed without a new version (registered at {version})")]
    Incompatible {
        /// The registered version.
        version: u32,
    },
    /// The name cannot be a task class segment.
    #[error(transparent)]
    InvalidName(#[from] InvalidSectionName),
    /// The timeout is not a whole number of milliseconds, the precision the catalog stores.
    #[error("a section timeout must be a whole number of milliseconds")]
    TimeoutPrecision,
}

/// The registration rule every [`SectionCatalog`] applies: what `registration` makes of
/// `current`.
///
/// A new section, a higher version, or the same version with a compatible change is accepted;
/// a gone section comes back live. The name must be a valid section name and the timeout a
/// whole number of milliseconds, whoever built the spec. A newer sighting is kept.
///
/// # Errors
/// The [`RegisterRefusal`] that refuses it.
pub fn apply_registration(
    current: Option<&CatalogEntry>,
    registration: Registration,
    now: OffsetDateTime,
) -> Result<CatalogEntry, RegisterRefusal> {
    check_name(&registration.spec.name)?;
    if registration
        .spec
        .timeout
        .is_some_and(|t| t.subsec_nanos() % 1_000_000 != 0 || u64::try_from(t.as_millis()).is_err())
    {
        return Err(RegisterRefusal::TimeoutPrecision);
    }
    let Some(current) = current else {
        return Ok(CatalogEntry::new(registration, now));
    };
    if current.owner != registration.owner {
        return Err(RegisterRefusal::OtherOwner);
    }
    let version = current.spec.version;
    if registration.spec.version < version {
        return Err(RegisterRefusal::OlderVersion { current: version });
    }
    if registration.spec.version == version && !current.spec.compatible_with(&registration.spec) {
        return Err(RegisterRefusal::Incompatible { version });
    }
    Ok(CatalogEntry {
        registered_at: current.registered_at,
        last_seen: current.last_seen.max(now),
        ..CatalogEntry::new(registration, now)
    })
}

/// What happens to the tasks of a section marked gone.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(Serialize, Deserialize))]
#[cfg_attr(feature = "serde", serde(rename_all = "snake_case"))]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
pub enum GonePolicy {
    /// Its tasks fail permanently, failing their jobs with a message that names the section.
    #[default]
    Fail,
    /// An export leaves the section out (an empty part) and the job goes on; an erasure still
    /// fails, since skipping it would report data as erased that may still exist.
    SkipExports,
}

/// The persisted section registry.
///
/// # Errors
/// Every method returns [`StoreError::Backend`] when the backing store fails and
/// [`StoreError::Corrupt`] when a stored value does not parse; a refused registration is an
/// outcome, not an error.
#[async_trait]
pub trait SectionCatalog: Send + Sync {
    /// Registers or refreshes a section under [`apply_registration`]'s rule, atomically:
    /// concurrent registrations of one section apply one after the other.
    async fn register(
        &self,
        registration: Registration,
        now: OffsetDateTime,
    ) -> Result<Result<CatalogEntry, RegisterRefusal>, StoreError>;

    /// Records that `owner`'s section `name` is serving its work, bringing a gone section back.
    /// `false` when no such section is registered to `owner`.
    async fn seen(&self, name: &str, owner: &str, now: OffsetDateTime) -> Result<bool, StoreError>;

    /// Every registered section, live or gone, by name.
    async fn sections(&self) -> Result<Vec<CatalogEntry>, StoreError>;

    /// Marks every live section last seen before `unseen_since` gone, as of `now`, and returns
    /// their names.
    async fn mark_gone(
        &self,
        unseen_since: OffsetDateTime,
        now: OffsetDateTime,
    ) -> Result<Vec<String>, StoreError>;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(version: u32) -> SectionSpec {
        SectionSpec::new(
            "orders",
            version,
            SectionInfo::new("p", "b", "r", "x"),
            ExportPolicy::Exported,
            ErasePolicy::Explicit,
        )
        .expect("a valid name")
    }

    fn registration(version: u32, owner: &str) -> Registration {
        Registration::new(spec(version), owner, Protocol::new(1, 0), "test")
    }

    #[test]
    fn the_server_accepts_its_minor_version_and_the_one_before() {
        let server = Protocol::new(1, 3);
        assert!(server.accepts(Protocol::new(1, 3)));
        assert!(server.accepts(Protocol::new(1, 2)));
        assert!(!server.accepts(Protocol::new(1, 1)), "two minors behind");
        assert!(
            !server.accepts(Protocol::new(1, 4)),
            "newer than the server"
        );
        assert!(!server.accepts(Protocol::new(2, 3)), "another major");
        assert!(Protocol::new(1, 0).accepts(Protocol::new(1, 0)));
    }

    #[test]
    fn a_name_must_fit_a_task_class() {
        assert_eq!(spec(1).class().expect("class").as_str(), "svc.orders");
        let long = "a".repeat(MAX_SECTION_NAME_LEN + 1);
        let err = SectionSpec::new(
            long,
            1,
            SectionInfo::new("p", "b", "r", "x"),
            ExportPolicy::Exported,
            ErasePolicy::Explicit,
        );
        assert_eq!(err, Err(InvalidSectionName));
        assert!(
            SectionSpec::new(
                "Orders",
                1,
                SectionInfo::new("p", "b", "r", "x"),
                ExportPolicy::Exported,
                ErasePolicy::Explicit,
            )
            .is_err()
        );
    }

    #[test]
    fn registration_follows_owner_version_and_compatibility() {
        let t0 = OffsetDateTime::UNIX_EPOCH;
        let t1 = t0 + Duration::from_secs(60);
        let first = apply_registration(None, registration(2, "a"), t0).expect("new");
        assert_eq!(
            apply_registration(Some(&first), registration(2, "b"), t1),
            Err(RegisterRefusal::OtherOwner)
        );
        assert_eq!(
            apply_registration(Some(&first), registration(1, "a"), t1),
            Err(RegisterRefusal::OlderVersion { current: 2 })
        );
        let mut changed = registration(2, "a");
        changed.spec.erase_policy = ErasePolicy::Cascade;
        assert_eq!(
            apply_registration(Some(&first), changed.clone(), t1),
            Err(RegisterRefusal::Incompatible { version: 2 })
        );
        changed.spec.version = 3;
        let next = apply_registration(Some(&first), changed, t1).expect("a new version");
        assert_eq!(next.registered_at, t0);
        assert_eq!(next.last_seen, t1);
        let mut described = registration(2, "a");
        described.spec.info = SectionInfo::new("other", "b", "r", "x");
        assert!(apply_registration(Some(&first), described, t1).is_ok());
    }

    #[test]
    fn a_spec_round_trips_through_json() {
        let mut spec = spec(4);
        spec.timeout = Some(Duration::from_millis(1500));
        spec.namespace = Some(Namespace::new("email").expect("namespace"));
        let json = serde_json::to_value(&spec).expect("serializes");
        assert_eq!(json["timeout"], 1500);
        let back: SectionSpec = serde_json::from_value(json).expect("deserializes");
        assert_eq!(back, spec);
    }

    #[test]
    fn registration_refuses_a_bad_name_and_a_sub_millisecond_timeout() {
        let t0 = OffsetDateTime::UNIX_EPOCH;
        let mut bad_name = registration(1, "a");
        bad_name.spec.name = "Orders".to_owned();
        assert_eq!(
            apply_registration(None, bad_name, t0),
            Err(RegisterRefusal::InvalidName(InvalidSectionName))
        );
        let mut fine = registration(1, "a");
        fine.spec.timeout = Some(Duration::from_millis(1500));
        assert!(apply_registration(None, fine, t0).is_ok());
        let mut micros = registration(1, "a");
        micros.spec.timeout = Some(Duration::from_micros(1500));
        assert_eq!(
            apply_registration(None, micros, t0),
            Err(RegisterRefusal::TimeoutPrecision)
        );
    }

    #[test]
    fn a_late_registration_keeps_the_newer_sighting() {
        let t0 = OffsetDateTime::UNIX_EPOCH;
        let t2 = t0 + Duration::from_secs(120);
        let mut current = apply_registration(None, registration(1, "a"), t0).expect("new");
        current.last_seen = t2;
        let again = apply_registration(Some(&current), registration(1, "a"), t0).expect("same");
        assert_eq!(again.last_seen, t2);
        let later = t2 + Duration::from_secs(1);
        let newer = apply_registration(Some(&current), registration(2, "a"), later).expect("v2");
        assert_eq!(newer.last_seen, later);
    }
}
