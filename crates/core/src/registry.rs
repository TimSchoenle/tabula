//! The set of sections a host registers with the engine.

use std::collections::BTreeMap;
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
}

/// Sections by name. Names are unique, so a section is found by the name stored on its tasks.
#[derive(Clone, Default)]
pub struct SectionRegistry {
    sections: BTreeMap<String, Arc<dyn Section>>,
    erasers: BTreeMap<String, Arc<dyn SectionEraser>>,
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
        })
    }

    /// Attaches erasers, one per section name. An eraser for a section that is not registered is
    /// rejected.
    ///
    /// # Errors
    /// Returns [`RegistryError::UnknownSection`] for an eraser whose name is not registered and
    /// [`RegistryError::Duplicate`] when two erasers share a name.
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
        Ok(self)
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

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use async_trait::async_trait;
    use time::OffsetDateTime;

    use super::*;
    use crate::id::SubjectRef;
    use crate::model::Partition;
    use crate::section::{ErasePolicy, ExportPolicy, RowSink, Section, SectionError, SectionInfo};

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
            _subject: &SubjectRef,
            _partition: &Partition,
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
