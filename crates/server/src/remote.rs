//! The engine's view of remote sections: registry entries built from the catalog, whose work
//! runs in the services that registered them.

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;

use async_trait::async_trait;
use tabula_core::{
    CatalogEntry, EraseContext, ErasePolicy, ExportPolicy, ExtractContext, GonePolicy, Namespace,
    Partition, PlanContext, RegistryError, RowSink, Section, SectionEraser, SectionError,
    SectionInfo, SectionRegistry, TaskClass,
};

/// A registered section, as the engine's planner sees it. Its tasks are in its class
/// `svc.<name>`, which only its service claims, so the engine's own worker never runs them; if
/// one ever does, it fails permanently rather than pretend.
struct RemoteSection {
    name: String,
    info: SectionInfo,
    export_policy: ExportPolicy,
    erase_policy: ErasePolicy,
    namespace: Option<Namespace>,
    timeout: Option<Duration>,
    class: TaskClass,
    after: Vec<&'static str>,
    gone: Option<GonePolicy>,
}

const NOT_HERE: &str = "a remote section's work runs in its service";

impl RemoteSection {
    fn new(
        entry: &CatalogEntry,
        after: Vec<&'static str>,
        gone: Option<GonePolicy>,
    ) -> Option<Self> {
        Some(Self {
            name: entry.spec.name.clone(),
            info: entry.spec.info.clone(),
            export_policy: entry.spec.export_policy.clone(),
            erase_policy: entry.spec.erase_policy.clone(),
            namespace: entry.spec.namespace.clone(),
            timeout: entry.spec.timeout,
            class: entry.spec.class().ok()?,
            after,
            gone,
        })
    }

    fn gone_error(&self) -> SectionError {
        SectionError::permanent(format!(
            "section {} is gone: its service stopped claiming work",
            self.name
        ))
    }
}

#[async_trait]
impl Section for RemoteSection {
    fn name(&self) -> &str {
        &self.name
    }

    fn describe(&self) -> SectionInfo {
        self.info.clone()
    }

    fn export_policy(&self) -> ExportPolicy {
        self.export_policy.clone()
    }

    fn erase_policy(&self) -> ErasePolicy {
        self.erase_policy.clone()
    }

    fn timeout(&self) -> Option<Duration> {
        self.timeout
    }

    fn task_class(&self, _cost: u64) -> Option<TaskClass> {
        Some(self.class.clone())
    }

    fn namespace(&self) -> Option<Namespace> {
        self.namespace.clone()
    }

    async fn plan(&self, _cx: &PlanContext<'_>) -> Result<Vec<Partition>, SectionError> {
        match self.gone {
            Some(GonePolicy::SkipExports) => Ok(Vec::new()),
            Some(_) => Err(self.gone_error()),
            None => Err(SectionError::permanent(NOT_HERE)),
        }
    }

    async fn extract(
        &self,
        _cx: &ExtractContext<'_>,
        _sink: &mut dyn RowSink,
    ) -> Result<(), SectionError> {
        match self.gone {
            // Planned before the section went: its partitions become empty parts.
            Some(GonePolicy::SkipExports) => Ok(()),
            Some(_) => Err(self.gone_error()),
            None => Err(SectionError::permanent(NOT_HERE)),
        }
    }
}

#[async_trait]
impl SectionEraser for RemoteSection {
    fn name(&self) -> &str {
        &self.name
    }

    fn after(&self) -> &[&str] {
        &self.after
    }

    async fn erase(&self, _cx: &EraseContext<'_>, _batch: &Partition) -> Result<u64, SectionError> {
        // Never skipped: an erasure reported done while the data may still exist is worse than
        // a failed one.
        Err(match self.gone {
            Some(_) => self.gone_error(),
            None => SectionError::permanent(NOT_HERE),
        })
    }

    async fn verify_erased(&self, _cx: &EraseContext<'_>) -> Result<bool, SectionError> {
        Err(match self.gone {
            Some(_) => self.gone_error(),
            None => SectionError::permanent(NOT_HERE),
        })
    }
}

/// The registries the server's own workers run on, from the catalog.
pub struct CatalogRegistries {
    /// Every registered section, live or gone, for planning and assembly.
    pub all: SectionRegistry,
    /// The gone sections, whose tasks the server settles itself under the [`GonePolicy`].
    pub gone: SectionRegistry,
    /// The classes of the gone sections, for the worker that settles their tasks.
    pub gone_classes: Vec<TaskClass>,
}

/// Interns a section name: the registry keeps erase-order dependencies as `&'static str`, and a
/// registry is rebuilt whenever the catalog changes, so each distinct name is leaked once,
/// bounded by the names ever registered.
fn intern(name: &str) -> &'static str {
    static NAMES: OnceLock<Mutex<BTreeSet<&'static str>>> = OnceLock::new();
    let names = NAMES.get_or_init(Mutex::default);
    let mut names = names
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(known) = names.get(name) {
        return known;
    }
    let leaked: &'static str = Box::leak(name.to_owned().into_boxed_str());
    names.insert(leaked);
    leaked
}

/// Builds the registries from the catalog.
///
/// An `erase_after` naming a section that is not
/// registered or not erased by its service is dropped with a warning, so one service's stale
/// order cannot stop every job.
///
/// # Errors
/// [`RegistryError`] when the erase order has a cycle.
pub fn catalog_registries(
    entries: &[CatalogEntry],
    gone: GonePolicy,
) -> Result<CatalogRegistries, RegistryError> {
    let erasable = |gone_only: bool| -> BTreeSet<&str> {
        entries
            .iter()
            .filter(|e| e.spec.erasable && (!gone_only || !e.is_live()))
            .map(|e| e.spec.name.as_str())
            .collect()
    };
    let (all_erasable, gone_erasable) = (erasable(false), erasable(true));
    let after_in = |entry: &CatalogEntry, known: &BTreeSet<&str>| -> Vec<&'static str> {
        entry
            .spec
            .erase_after
            .iter()
            .filter(|a| known.contains(a.as_str()))
            .map(|a| intern(a))
            .collect()
    };
    let mut all = (
        Vec::<Arc<dyn Section>>::new(),
        Vec::<Arc<dyn SectionEraser>>::new(),
    );
    let mut dead = (
        Vec::<Arc<dyn Section>>::new(),
        Vec::<Arc<dyn SectionEraser>>::new(),
    );
    let mut gone_classes = Vec::new();
    for entry in entries {
        for a in &entry.spec.erase_after {
            if !all_erasable.contains(a.as_str()) {
                tracing::warn!(section = %entry.spec.name, after = %a, "tabula ignores an erase order on a section without an eraser");
            }
        }
        let Some(live) = RemoteSection::new(entry, after_in(entry, &all_erasable), None) else {
            tracing::error!(section = %entry.spec.name, "tabula skips a section whose name is not a class");
            continue;
        };
        let live = Arc::new(live);
        all.0.push(live.clone());
        if entry.spec.erasable {
            all.1.push(live);
        }
        if entry.is_live() {
            continue;
        }
        // A gone eraser may only wait for gone erasers: live ones are not in its registry.
        if let Some(gone) = RemoteSection::new(entry, after_in(entry, &gone_erasable), Some(gone)) {
            gone_classes.push(gone.class.clone());
            let gone = Arc::new(gone);
            dead.0.push(gone.clone());
            if entry.spec.erasable {
                dead.1.push(gone);
            }
        }
    }
    Ok(CatalogRegistries {
        all: SectionRegistry::new(all.0)?.with_erasers(all.1)?,
        gone: SectionRegistry::new(dead.0)?.with_erasers(dead.1)?,
        gone_classes,
    })
}
