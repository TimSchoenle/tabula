//! The set of sections a host registers with the engine.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use crate::id::SectionName;
use crate::section::{Section, SectionEraser};

/// Error returned when a section cannot be registered.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum RegistryError {
    /// Two sections share a name.
    #[error("duplicate section name {0:?}")]
    Duplicate(String),
    /// The name is empty, too long, has a character outside `[a-z0-9_-]`, or is a Windows device
    /// name. Names go into blob keys and metric labels, so they are kept to a safe alphabet.
    #[error("invalid section name {0:?}: use 1 to 64 characters of [a-z0-9_-], not a device name")]
    InvalidName(String),
    /// An eraser names a section that is not registered.
    #[error("eraser for unknown section {0:?}")]
    UnknownSection(String),
    /// An eraser orders itself after a section that has no eraser.
    #[error("section {section:?} is erased after {after:?}, which has no eraser")]
    UnknownDependency {
        /// The section declaring the order.
        section: String,
        /// The name it declared.
        after: String,
    },
    /// The erase order has a cycle through the named section.
    #[error("the erase order has a cycle through section {0:?}")]
    Cycle(String),
}

/// Sections by name. Names are unique, so a section is found by the name stored on its tasks.
#[derive(Clone, Default)]
pub struct SectionRegistry {
    sections: BTreeMap<String, Arc<dyn Section>>,
    erasers: BTreeMap<String, Arc<dyn SectionEraser>>,
    levels: Vec<Vec<String>>,
}

impl SectionRegistry {
    /// Builds a registry, rejecting invalid and duplicate names.
    ///
    /// # Errors
    /// Returns [`RegistryError::InvalidName`] for a name outside the allowed alphabet and
    /// [`RegistryError::Duplicate`] for the first name that was already taken.
    pub fn new(sections: Vec<Arc<dyn Section>>) -> Result<Self, RegistryError> {
        let mut map = BTreeMap::new();
        for section in sections {
            let name = section.name().to_owned();
            if SectionName::new(name.as_str()).is_err() {
                return Err(RegistryError::InvalidName(name));
            }
            if map.contains_key(&name) {
                return Err(RegistryError::Duplicate(name));
            }
            map.insert(name, section);
        }
        Ok(Self {
            sections: map,
            erasers: BTreeMap::new(),
            levels: Vec::new(),
        })
    }

    /// Attaches erasers, one per section name, and orders them into erase levels. An eraser for
    /// a section that is not registered is rejected.
    ///
    /// # Errors
    /// Returns [`RegistryError::UnknownSection`] for an eraser whose name is not registered,
    /// [`RegistryError::Duplicate`] when two erasers share a name,
    /// [`RegistryError::UnknownDependency`] for an order naming a section without an eraser, and
    /// [`RegistryError::Cycle`] for an order that loops.
    pub fn with_erasers(
        mut self,
        erasers: Vec<Arc<dyn SectionEraser>>,
    ) -> Result<Self, RegistryError> {
        for eraser in erasers {
            let name = eraser.name().to_owned();
            if !self.sections.contains_key(&name) {
                return Err(RegistryError::UnknownSection(name));
            }
            if self.erasers.contains_key(&name) {
                return Err(RegistryError::Duplicate(name));
            }
            self.erasers.insert(name, eraser);
        }
        self.levels = levels(&self.erasers)?;
        Ok(self)
    }

    /// The sections with an eraser, grouped into levels: every section of a level is erased
    /// after every section it names in [`SectionEraser::after`], which sit in earlier levels.
    /// Names within a level are in name order.
    #[must_use]
    pub fn erase_levels(&self) -> &[Vec<String>] {
        &self.levels
    }

    /// Looks up a section by name.
    #[must_use]
    pub fn get(&self, name: &str) -> Option<&Arc<dyn Section>> {
        self.sections.get(name)
    }

    /// Looks up a section's eraser by name.
    #[must_use]
    pub fn eraser(&self, name: &str) -> Option<&Arc<dyn SectionEraser>> {
        self.erasers.get(name)
    }

    /// Iterates over erasers in name order.
    pub fn erasers(&self) -> impl Iterator<Item = &Arc<dyn SectionEraser>> {
        self.erasers.values()
    }

    /// Iterates over sections in name order.
    pub fn iter(&self) -> impl Iterator<Item = &Arc<dyn Section>> {
        self.sections.values()
    }

    /// Number of registered sections.
    #[must_use]
    pub fn len(&self) -> usize {
        self.sections.len()
    }

    /// Whether no section is registered.
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.sections.is_empty()
    }
}

/// Layers the erasers by their declared order.
fn levels(
    erasers: &BTreeMap<String, Arc<dyn SectionEraser>>,
) -> Result<Vec<Vec<String>>, RegistryError> {
    let mut pending: BTreeMap<&str, BTreeSet<&str>> = BTreeMap::new();
    for (name, eraser) in erasers {
        let mut deps = BTreeSet::new();
        for after in eraser.after() {
            if !erasers.contains_key(*after) {
                return Err(RegistryError::UnknownDependency {
                    section: name.clone(),
                    after: (*after).to_owned(),
                });
            }
            deps.insert(*after);
        }
        pending.insert(name.as_str(), deps);
    }
    let mut placed: BTreeSet<&str> = BTreeSet::new();
    let mut levels = Vec::new();
    while !pending.is_empty() {
        let ready: Vec<&str> = pending
            .iter()
            .filter(|(_, deps)| deps.iter().all(|d| placed.contains(d)))
            .map(|(name, _)| *name)
            .collect();
        let Some(first) = pending.keys().next() else {
            break;
        };
        if ready.is_empty() {
            return Err(RegistryError::Cycle((*first).to_owned()));
        }
        for name in &ready {
            pending.remove(name);
            placed.insert(name);
        }
        levels.push(ready.into_iter().map(str::to_owned).collect());
    }
    Ok(levels)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use time::OffsetDateTime;

    use super::*;
    use crate::id::SubjectRef;
    use crate::model::Partition;
    use crate::section::{
        ErasePolicy, ExportPolicy, RowSink, Section, SectionEraser, SectionError, SectionInfo,
    };
    use crate::{EraseContext, ExtractContext};

    struct Named(&'static str);

    #[async_trait]
    impl Section for Named {
        fn name(&self) -> &str {
            self.0
        }

        fn describe(&self) -> SectionInfo {
            SectionInfo::new("", "", "", "")
        }

        fn export_policy(&self) -> ExportPolicy {
            ExportPolicy::Exported
        }

        fn erase_policy(&self) -> ErasePolicy {
            ErasePolicy::Explicit
        }

        async fn plan(
            &self,
            _subject: &SubjectRef,
            _as_of: OffsetDateTime,
        ) -> Result<Vec<Partition>, SectionError> {
            Ok(Vec::new())
        }

        async fn extract(
            &self,
            _cx: &ExtractContext<'_>,
            _sink: &mut dyn RowSink,
        ) -> Result<(), SectionError> {
            Ok(())
        }
    }

    #[test]
    fn rejects_two_sections_with_the_same_name() {
        let result = SectionRegistry::new(vec![
            Arc::new(Named("orders")) as Arc<dyn Section>,
            Arc::new(Named("orders")) as Arc<dyn Section>,
        ]);
        assert_eq!(
            result.map(|_| ()),
            Err(RegistryError::Duplicate("orders".to_owned()))
        );
    }

    /// A device name such as `con` passed the alphabet check but cannot be a blob key segment,
    /// so its first extract failed at runtime instead of at registration.
    #[test]
    fn rejects_names_outside_the_safe_alphabet() {
        let overlong: &'static str = Box::leak("x".repeat(65).into_boxed_str());
        for name in ["", "Orders", "a/b", "..", "a b", "con", "com1", overlong] {
            let result = SectionRegistry::new(vec![Arc::new(Named(name)) as Arc<dyn Section>]);
            assert_eq!(
                result.map(|_| ()),
                Err(RegistryError::InvalidName(name.to_owned())),
                "name {name:?}"
            );
        }
    }

    struct Eraser(&'static str, &'static [&'static str]);

    #[async_trait]
    impl SectionEraser for Eraser {
        fn name(&self) -> &str {
            self.0
        }

        fn after(&self) -> &[&str] {
            self.1
        }

        async fn erase(
            &self,
            _cx: &EraseContext<'_>,
            _batch: &Partition,
        ) -> Result<u64, SectionError> {
            Ok(0)
        }

        async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
            Ok(true)
        }
    }

    fn with(erasers: Vec<Eraser>) -> Result<SectionRegistry, RegistryError> {
        let sections = erasers
            .iter()
            .map(|e| Arc::new(Named(e.0)) as Arc<dyn Section>)
            .collect();
        SectionRegistry::new(sections)
            .expect("names are valid")
            .with_erasers(
                erasers
                    .into_iter()
                    .map(|e| Arc::new(e) as Arc<dyn SectionEraser>)
                    .collect(),
            )
    }

    /// A loop in the erase order would leave every section in it waiting for another, so the
    /// job would plan no task for them and report the subject erased with their rows still there.
    #[test]
    fn rejects_a_cycle_in_the_erase_order() {
        let result = with(vec![
            Eraser("a", &["c"]),
            Eraser("b", &["a"]),
            Eraser("c", &["b"]),
            Eraser("d", &[]),
        ]);
        assert!(
            matches!(result, Err(RegistryError::Cycle(_))),
            "{:?}",
            result.err()
        );
        let result = with(vec![Eraser("a", &["a"])]);
        assert_eq!(result.err(), Some(RegistryError::Cycle("a".to_owned())));
    }

    /// A misspelt dependency used to be silently satisfied, letting a section run before the one
    /// it must follow.
    #[test]
    fn rejects_an_order_naming_a_section_without_an_eraser() {
        let result = with(vec![Eraser("a", &["missing"])]);
        assert_eq!(
            result.err(),
            Some(RegistryError::UnknownDependency {
                section: "a".to_owned(),
                after: "missing".to_owned(),
            })
        );
    }

    #[test]
    fn layers_erasers_after_what_they_depend_on() {
        let registry = with(vec![
            Eraser("profile", &["sessions", "library"]),
            Eraser("library", &["sessions"]),
            Eraser("sessions", &[]),
            Eraser("audit", &[]),
        ])
        .expect("acyclic");
        assert_eq!(
            registry.erase_levels(),
            &[
                vec!["audit".to_owned(), "sessions".to_owned()],
                vec!["library".to_owned()],
                vec!["profile".to_owned()],
            ]
        );
    }

    #[test]
    fn accepts_distinct_names_and_finds_each_by_name() {
        let registry = SectionRegistry::new(vec![
            Arc::new(Named("orders")) as Arc<dyn Section>,
            Arc::new(Named("profile")) as Arc<dyn Section>,
        ])
        .expect("names are distinct");
        assert_eq!(registry.len(), 2);
        assert!(registry.get("orders").is_some());
        assert!(registry.get("missing").is_none());
    }
}
