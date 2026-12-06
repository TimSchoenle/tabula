//! Subject namespaces: the identifiers one data subject has in the systems a host exports from.
//!
//! A [`SubjectRef`](crate::SubjectRef) is the host's own id for a subject. Sections often key
//! their data by something else (an email address, a customer number, an account id in another
//! service), so a job carries [`SubjectIdentifiers`]: one identifier per [`Namespace`]. A section
//! names its namespace with [`Section::namespace`](crate::Section::namespace) and receives that
//! identifier in its contexts.
//!
//! The job's creator supplies the identifiers. Resolving them from the subject inside the engine
//! is a later step.

use std::collections::BTreeMap;
use std::fmt;

use serde::{Deserialize, Serialize};

use crate::id::{InvalidText, validate_text};

/// Maximum length of a [`Namespace`].
const MAX_NAMESPACE_LEN: usize = 64;

/// Maximum number of identifiers one job carries.
pub const MAX_IDENTIFIERS: usize = 32;

/// The name of a system of identifiers, such as `email` or `billing.customer`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Namespace(String);

/// A namespace that is not 1 to 64 characters of `a-z`, `0-9`, `.`, `_` and `-`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
#[error("a namespace is 1 to {MAX_NAMESPACE_LEN} characters of a-z, 0-9, '.', '_' and '-'")]
pub struct InvalidNamespace;

impl Namespace {
    /// Validates and wraps a namespace.
    ///
    /// # Errors
    /// [`InvalidNamespace`] unless `value` is 1 to 64 characters of `a-z`, `0-9`, `.`, `_` and
    /// `-`.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidNamespace> {
        let value = value.into();
        let valid = !value.is_empty()
            && value.len() <= MAX_NAMESPACE_LEN
            && value
                .bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"._-".contains(&b));
        if valid {
            Ok(Self(value))
        } else {
            Err(InvalidNamespace)
        }
    }

    /// Returns the namespace as text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for Namespace {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl TryFrom<String> for Namespace {
    type Error = InvalidNamespace;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Namespace> for String {
    fn from(value: Namespace) -> Self {
        value.0
    }
}

/// Why an identifier was not added to [`SubjectIdentifiers`].
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidIdentifiers {
    /// The identifier is blank or too long.
    #[error(transparent)]
    Identifier(#[from] InvalidText),
    /// A namespace is not valid.
    #[error(transparent)]
    Namespace(#[from] InvalidNamespace),
    /// More than [`MAX_IDENTIFIERS`] identifiers.
    #[error("a job carries at most {MAX_IDENTIFIERS} identifiers")]
    TooMany,
}

/// A data subject's identifiers, at most one per [`Namespace`].
///
/// Identifiers are personal data: `Debug` shows only the namespaces, and the engine never puts
/// an identifier into an error message. Erasing a subject clears them with the subject.
///
/// Serialized as a JSON object from namespace to identifier.
#[derive(Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(
    try_from = "BTreeMap<String, String>",
    into = "BTreeMap<String, String>"
)]
pub struct SubjectIdentifiers(BTreeMap<Namespace, String>);

impl SubjectIdentifiers {
    /// No identifiers: only sections without a namespace can run.
    #[must_use]
    pub const fn new() -> Self {
        Self(BTreeMap::new())
    }

    /// Adds `identifier` in `namespace`, replacing an earlier one there.
    ///
    /// # Errors
    /// [`InvalidIdentifiers::Identifier`] if the identifier is blank or longer than 256 bytes;
    /// [`InvalidIdentifiers::TooMany`] if this would be identifier number 33.
    pub fn with(
        mut self,
        namespace: Namespace,
        identifier: impl Into<String>,
    ) -> Result<Self, InvalidIdentifiers> {
        let identifier = identifier.into();
        validate_text("identifier", &identifier)?;
        if !self.0.contains_key(&namespace) && self.0.len() >= MAX_IDENTIFIERS {
            return Err(InvalidIdentifiers::TooMany);
        }
        self.0.insert(namespace, identifier);
        Ok(self)
    }

    /// The identifier in `namespace`, if the job has one.
    #[must_use]
    pub fn get(&self, namespace: &Namespace) -> Option<&str> {
        self.0.get(namespace).map(String::as_str)
    }

    /// The namespaces that have an identifier, in order.
    pub fn namespaces(&self) -> impl Iterator<Item = &Namespace> {
        self.0.keys()
    }

    /// Whether there are no identifiers.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Every `(namespace, identifier)` pair, in namespace order.
    pub fn iter(&self) -> impl Iterator<Item = (&Namespace, &str)> {
        self.0.iter().map(|(ns, id)| (ns, id.as_str()))
    }

    /// These identifiers plus those of `more` in namespaces this set has none in. An identifier
    /// already here is kept, so a resolver cannot replace what the host gave the job.
    ///
    /// # Errors
    /// [`InvalidIdentifiers::TooMany`] if the union holds more than [`MAX_IDENTIFIERS`].
    pub fn merged(mut self, more: Self) -> Result<Self, InvalidIdentifiers> {
        for (namespace, identifier) in more.0 {
            if self.0.contains_key(&namespace) {
                continue;
            }
            if self.0.len() >= MAX_IDENTIFIERS {
                return Err(InvalidIdentifiers::TooMany);
            }
            self.0.insert(namespace, identifier);
        }
        Ok(self)
    }
}

impl fmt::Debug for SubjectIdentifiers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("SubjectIdentifiers")
            .field(&self.0.keys().collect::<Vec<_>>())
            .finish()
    }
}

impl TryFrom<BTreeMap<String, String>> for SubjectIdentifiers {
    type Error = InvalidIdentifiers;

    fn try_from(value: BTreeMap<String, String>) -> Result<Self, Self::Error> {
        value
            .into_iter()
            .try_fold(Self::new(), |all, (namespace, identifier)| {
                all.with(Namespace::new(namespace)?, identifier)
            })
    }
}

impl From<SubjectIdentifiers> for BTreeMap<String, String> {
    fn from(value: SubjectIdentifiers) -> Self {
        value
            .0
            .into_iter()
            .map(|(namespace, identifier)| (namespace.0, identifier))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ns(name: &str) -> Namespace {
        Namespace::new(name).expect("namespace")
    }

    #[test]
    fn namespaces_are_short_lowercase_names() {
        for good in ["email", "billing.customer", "crm_v2-id", &"a".repeat(64)] {
            assert!(Namespace::new(good).is_ok(), "{good}");
        }
        for bad in ["", "Email", "e mail", "a:b", "ä", &"a".repeat(65)] {
            assert_eq!(Namespace::new(bad), Err(InvalidNamespace), "{bad}");
        }
    }

    #[test]
    fn an_identifier_is_looked_up_by_its_namespace() {
        let ids = SubjectIdentifiers::new()
            .with(ns("email"), "a@example.org")
            .and_then(|ids| ids.with(ns("crm"), "C-17"))
            .expect("identifiers");
        assert_eq!(ids.get(&ns("email")), Some("a@example.org"));
        assert_eq!(ids.get(&ns("crm")), Some("C-17"));
        assert_eq!(ids.get(&ns("billing")), None);
        let replaced = ids.with(ns("crm"), "C-18").expect("replaced");
        assert_eq!(replaced.get(&ns("crm")), Some("C-18"));
        assert_eq!(replaced.namespaces().count(), 2);
    }

    #[test]
    fn blank_long_and_too_many_identifiers_are_rejected() {
        let empty = SubjectIdentifiers::new();
        assert!(matches!(
            empty.clone().with(ns("email"), "  "),
            Err(InvalidIdentifiers::Identifier(_))
        ));
        assert!(matches!(
            empty.clone().with(ns("email"), "x".repeat(257)),
            Err(InvalidIdentifiers::Identifier(_))
        ));
        let full = (0..MAX_IDENTIFIERS)
            .try_fold(empty, |ids, n| ids.with(ns(&format!("n{n}")), "x"))
            .expect("the most a job carries");
        assert_eq!(
            full.clone().with(ns("one-more"), "x"),
            Err(InvalidIdentifiers::TooMany)
        );
        assert!(full.with(ns("n0"), "y").is_ok(), "replacing is not adding");
    }

    #[test]
    fn debug_shows_namespaces_but_not_identifiers() {
        let ids = SubjectIdentifiers::new()
            .with(ns("email"), "a@example.org")
            .expect("identifiers");
        let shown = format!("{ids:?}");
        assert!(shown.contains("email"), "{shown}");
        assert!(!shown.contains("a@example.org"), "{shown}");
    }

    #[test]
    fn identifiers_round_trip_as_a_json_object_and_are_validated_on_read() {
        let ids = SubjectIdentifiers::new()
            .with(ns("email"), "a@example.org")
            .expect("identifiers");
        let json = serde_json::to_value(&ids).expect("serialize");
        assert_eq!(json, serde_json::json!({"email": "a@example.org"}));
        assert_eq!(
            serde_json::from_value::<SubjectIdentifiers>(json).expect("deserialize"),
            ids
        );
        assert!(
            serde_json::from_value::<SubjectIdentifiers>(serde_json::json!({"Email": "x"}))
                .is_err()
        );
        assert!(
            serde_json::from_value::<SubjectIdentifiers>(serde_json::json!({"email": ""})).is_err()
        );
    }

    #[test]
    fn a_merge_keeps_what_is_there_and_adds_the_rest() {
        let ns = |n: &str| Namespace::new(n).expect("namespace");
        let given = SubjectIdentifiers::new()
            .with(ns("email"), "a@example.org")
            .expect("given");
        let resolved = SubjectIdentifiers::new()
            .with(ns("email"), "b@example.org")
            .and_then(|r| r.with(ns("crm"), "c-1"))
            .expect("resolved");
        let merged = given.merged(resolved).expect("merged");
        assert_eq!(merged.get(&ns("email")), Some("a@example.org"));
        assert_eq!(merged.get(&ns("crm")), Some("c-1"));
        assert_eq!(merged.iter().count(), 2);
    }

    #[test]
    fn a_merge_past_the_limit_is_refused() {
        let full = (0..MAX_IDENTIFIERS).fold(SubjectIdentifiers::new(), |ids, n| {
            ids.with(Namespace::new(format!("n{n}")).expect("ns"), "x")
                .expect("fits")
        });
        let more = SubjectIdentifiers::new()
            .with(Namespace::new("extra").expect("ns"), "y")
            .expect("more");
        assert_eq!(full.merged(more), Err(InvalidIdentifiers::TooMany));
    }
}
