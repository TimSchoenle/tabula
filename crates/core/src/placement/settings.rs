//! A placement policy as configuration names it (`serde` feature).

use std::collections::BTreeMap;
use std::sync::Arc;

use super::{
    BlobClass, ByClass, InvalidStores, Placement, Region, Residency, Shards, Single, StoreId,
};

/// Where new blobs go, as a host's configuration holds it: per region, then per [`BlobClass`],
/// then spread over weighted stores.
///
/// One level reads `stores`, the weighted stores for every class, and optionally `part` and
/// `deliverable`, which replace `stores` for their class (tiers). A single store with any weight
/// above 0 takes everything; several are sharded by job ([`Shards`]), and weight 0 drains one.
/// The top level places jobs without a region. Each entry of `regions` is a level of its own for
/// jobs tagged with that [`Region`] ([`Residency`]): a job of a region not listed is refused,
/// never placed by the top level, and that holds when no region is listed at all.
///
/// ```toml
/// stores = { default = 1 }
///
/// [regions.eu]
/// stores = { eu-a = 1, eu-b = 2 }
/// part = { stores = { eu-local = 1 } }
/// ```
///
/// Read through serde, it is not checked until [`validate`](Self::validate) or
/// [`build`](Self::build).
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct PlacementSettings {
    /// Stores for every class of blob of a job without a region, by id, each with its weight.
    #[serde(default)]
    pub stores: BTreeMap<StoreId, u32>,
    /// Stores for parts, the extracted rows, in place of `stores`.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(nested))]
    pub part: Option<ClassSettings>,
    /// Stores for deliverables, the volumes, in place of `stores`.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(nested))]
    pub deliverable: Option<ClassSettings>,
    /// Placement of the jobs tagged with each region.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(element))]
    pub regions: BTreeMap<Region, RegionSettings>,
}

/// The placement of one region's jobs: [`PlacementSettings`] without regions of its own.
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct RegionSettings {
    /// Stores for every class of blob, by id, each with its weight.
    #[serde(default)]
    pub stores: BTreeMap<StoreId, u32>,
    /// Stores for parts, in place of `stores`.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(nested))]
    pub part: Option<ClassSettings>,
    /// Stores for deliverables, in place of `stores`.
    #[serde(default)]
    #[cfg_attr(feature = "describe", config(nested))]
    pub deliverable: Option<ClassSettings>,
}

/// The stores of one [`BlobClass`].
#[derive(Clone, Debug, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(feature = "describe", derive(terrace_describe::Describe))]
#[non_exhaustive]
pub struct ClassSettings {
    /// The stores, by id, each with its weight.
    pub stores: BTreeMap<StoreId, u32>,
}

impl ClassSettings {
    /// The class placed over `stores`.
    #[must_use]
    pub fn new(stores: BTreeMap<StoreId, u32>) -> Self {
        Self { stores }
    }
}

impl RegionSettings {
    /// A region whose blobs of every class are spread over `stores`.
    #[must_use]
    pub fn new(stores: BTreeMap<StoreId, u32>) -> Self {
        Self {
            stores,
            ..Self::default()
        }
    }
}

/// Error returned for [`PlacementSettings`] that do not make a policy.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidPlacement {
    /// Neither the top level nor any region places a blob.
    #[error("placement names no store: set `stores`, or a region's")]
    Empty,
    /// A level places one class of blob but not the other.
    #[error("{} places no {} blob: set `stores` or `{}`", level(.region.as_ref()), .class.as_str(), .class.as_str())]
    Incomplete {
        /// The region, or `None` for the top level.
        region: Option<Region>,
        /// The class without stores.
        class: BlobClass,
    },
    /// A set of stores has no weight above 0.
    #[error("{}: {source}", level(.region.as_ref()))]
    Stores {
        /// The region, or `None` for the top level.
        region: Option<Region>,
        /// Why the set was refused.
        source: InvalidStores,
    },
    /// A store is named that is not configured.
    #[error("placement names blob store {0}, which is not configured")]
    UnknownStore(StoreId),
}

fn level(region: Option<&Region>) -> String {
    region.map_or_else(|| "placement".to_owned(), |r| format!("region {r}"))
}

impl PlacementSettings {
    /// Every job without a region, every class, in one store.
    #[must_use]
    pub fn single(store: StoreId) -> Self {
        Self {
            stores: BTreeMap::from([(store, 1)]),
            ..Self::default()
        }
    }

    /// The same settings, placing jobs of `region` by `settings`.
    #[must_use]
    pub fn with_region(mut self, region: Region, settings: RegionSettings) -> Self {
        self.regions.insert(region, settings);
        self
    }

    /// Checks that the settings make a policy and name only `configured` stores, without
    /// building it.
    ///
    /// # Errors
    /// As [`build`](Self::build), and [`InvalidPlacement::UnknownStore`] for a store id that is
    /// not among `configured`.
    pub fn validate<'a>(
        &self,
        configured: impl IntoIterator<Item = &'a StoreId>,
    ) -> Result<(), InvalidPlacement> {
        self.build()?;
        let configured: Vec<&StoreId> = configured.into_iter().collect();
        let levels = std::iter::once((&self.stores, &self.part, &self.deliverable)).chain(
            self.regions
                .values()
                .map(|r| (&r.stores, &r.part, &r.deliverable)),
        );
        for (stores, part, deliverable) in levels {
            let classes = [part, deliverable].into_iter().flatten();
            for id in stores.keys().chain(classes.flat_map(|c| c.stores.keys())) {
                if !configured.contains(&id) {
                    return Err(InvalidPlacement::UnknownStore(id.clone()));
                }
            }
        }
        Ok(())
    }

    /// The policy, for [`BlobStores::new`](crate::BlobStores::new).
    ///
    /// # Errors
    /// [`InvalidPlacement::Empty`] when nothing is placed, [`InvalidPlacement::Incomplete`] when
    /// a level places one class of blob but not the other, [`InvalidPlacement::Stores`] when a
    /// set of stores has no weight above 0.
    pub fn build(&self) -> Result<Arc<dyn Placement>, InvalidPlacement> {
        let top = build_level(
            None,
            &self.stores,
            self.part.as_ref(),
            self.deliverable.as_ref(),
        )?;
        if self.regions.is_empty() && top.is_none() {
            return Err(InvalidPlacement::Empty);
        }
        // Always behind `Residency`, even without regions: a job tagged with a region these
        // settings do not list is refused, never placed in the top-level stores.
        let mut residency = Residency::new();
        for (region, settings) in &self.regions {
            let policy = build_level(
                Some(region),
                &settings.stores,
                settings.part.as_ref(),
                settings.deliverable.as_ref(),
            )?
            .ok_or_else(|| InvalidPlacement::Incomplete {
                region: Some(region.clone()),
                class: BlobClass::Part,
            })?;
            residency = residency.region(region.clone(), policy);
        }
        if let Some(top) = top {
            residency = residency.with_fallback(top);
        }
        Ok(Arc::new(residency))
    }
}

/// One level's policy, or `None` when it names no store at all.
fn build_level(
    region: Option<&Region>,
    stores: &BTreeMap<StoreId, u32>,
    part: Option<&ClassSettings>,
    deliverable: Option<&ClassSettings>,
) -> Result<Option<Arc<dyn Placement>>, InvalidPlacement> {
    let spread = |stores: &BTreeMap<StoreId, u32>| spread(region, stores);
    let base = if stores.is_empty() {
        None
    } else {
        Some(spread(stores)?)
    };
    let part = part.map(|c| spread(&c.stores)).transpose()?;
    let deliverable = deliverable.map(|c| spread(&c.stores)).transpose()?;
    let incomplete = |class| InvalidPlacement::Incomplete {
        region: region.cloned(),
        class,
    };
    let policy: Arc<dyn Placement> = match (base, part, deliverable) {
        (None, None, None) => return Ok(None),
        (Some(base), None, None) => base,
        (base, part, deliverable) => {
            let fallback = match (&base, &deliverable, &part) {
                (Some(base), _, _) => Arc::clone(base),
                (None, Some(deliverable), Some(_)) => Arc::clone(deliverable),
                (None, None, _) => return Err(incomplete(BlobClass::Deliverable)),
                (None, _, None) => return Err(incomplete(BlobClass::Part)),
            };
            let mut by_class = ByClass::new(fallback);
            if let Some(part) = part {
                by_class = by_class.with(BlobClass::Part, part);
            }
            if let Some(deliverable) = deliverable {
                by_class = by_class.with(BlobClass::Deliverable, deliverable);
            }
            Arc::new(by_class)
        }
    };
    Ok(Some(policy))
}

/// One store as [`Single`], several as [`Shards`].
fn spread(
    region: Option<&Region>,
    stores: &BTreeMap<StoreId, u32>,
) -> Result<Arc<dyn Placement>, InvalidPlacement> {
    let refused = |source| InvalidPlacement::Stores {
        region: region.cloned(),
        source,
    };
    let mut weighted = stores.iter().filter(|(_, weight)| **weight > 0);
    match (weighted.next(), weighted.next()) {
        (None, _) => Err(refused(InvalidStores::Empty)),
        (Some((id, _)), None) if stores.len() == 1 => Ok(Arc::new(Single(id.clone()))),
        _ => Ok(Arc::new(
            Shards::new(stores.iter().map(|(id, w)| (id.clone(), *w))).map_err(refused)?,
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{JobId, PlaceRequest, Unplaceable};

    fn id(s: &str) -> StoreId {
        StoreId::new(s).expect("id")
    }

    fn weights(entries: &[(&str, u32)]) -> BTreeMap<StoreId, u32> {
        entries.iter().map(|(s, w)| (id(s), *w)).collect()
    }

    fn place(
        policy: &dyn Placement,
        class: BlobClass,
        region: Option<&Region>,
    ) -> Result<StoreId, Unplaceable> {
        policy
            .place(&PlaceRequest::new(class, JobId::new()).with_region(region))
            .map(|location| location.store)
    }

    #[test]
    fn settings_read_from_json_compose_regions_tiers_and_shards() {
        let settings: PlacementSettings = serde_json::from_value(serde_json::json!({
            "stores": { "default": 1 },
            "regions": {
                "eu": {
                    "stores": { "eu-a": 1, "eu-b": 2 },
                    "part": { "stores": { "eu-local": 1 } }
                }
            }
        }))
        .expect("parse");
        let all = [id("default"), id("eu-a"), id("eu-b"), id("eu-local")];
        settings.validate(&all).expect("valid");
        let policy = settings.build().expect("policy");
        let eu = Region::new("eu").expect("region");
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, Some(&eu)),
            Ok(id("eu-local"))
        );
        for _ in 0..50 {
            let store = place(policy.as_ref(), BlobClass::Deliverable, Some(&eu)).expect("placed");
            assert!([id("eu-a"), id("eu-b")].contains(&store), "{store}");
        }
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, None),
            Ok(id("default"))
        );
        let us = Region::new("us").expect("region");
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, Some(&us)),
            Err(Unplaceable::UnknownRegion(us))
        );
        assert_eq!(
            settings.validate(&all[1..]),
            Err(InvalidPlacement::UnknownStore(id("default")))
        );
    }

    /// Pins residency without regions: settings that list none still refuse a tagged job
    /// instead of placing it in the top-level stores.
    #[test]
    fn a_tagged_job_is_refused_when_no_region_is_listed() {
        let policy = PlacementSettings::single(id("default"))
            .build()
            .expect("policy");
        let eu = Region::new("eu").expect("region");
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, Some(&eu)),
            Err(Unplaceable::UnknownRegion(eu))
        );
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, None),
            Ok(id("default"))
        );
    }

    #[test]
    fn regions_without_a_top_level_refuse_jobs_without_a_region() {
        let eu = Region::new("eu").expect("region");
        let settings = PlacementSettings::default()
            .with_region(eu.clone(), RegionSettings::new(weights(&[("eu-a", 1)])));
        let policy = settings.build().expect("policy");
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, Some(&eu)),
            Ok(id("eu-a"))
        );
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, None),
            Err(Unplaceable::NoRegion)
        );
    }

    #[test]
    fn tiers_without_shared_stores_need_both_classes() {
        let mut settings = PlacementSettings {
            part: Some(ClassSettings::new(weights(&[("local", 1)]))),
            ..PlacementSettings::default()
        };
        assert_eq!(
            settings.build().err(),
            Some(InvalidPlacement::Incomplete {
                region: None,
                class: BlobClass::Deliverable
            })
        );
        settings.deliverable = Some(ClassSettings::new(weights(&[("bucket", 1)])));
        let policy = settings.build().expect("policy");
        assert_eq!(
            place(policy.as_ref(), BlobClass::Part, None),
            Ok(id("local"))
        );
        assert_eq!(
            place(policy.as_ref(), BlobClass::Deliverable, None),
            Ok(id("bucket"))
        );
    }

    #[test]
    fn empty_and_fully_drained_settings_are_refused() {
        assert_eq!(
            PlacementSettings::default().build().err(),
            Some(InvalidPlacement::Empty)
        );
        let drained = PlacementSettings {
            stores: weights(&[("a", 0), ("b", 0)]),
            ..PlacementSettings::default()
        };
        assert_eq!(
            drained.build().err(),
            Some(InvalidPlacement::Stores {
                region: None,
                source: InvalidStores::Empty
            })
        );
        let eu = Region::new("eu").expect("region");
        let empty_region =
            PlacementSettings::single(id("a")).with_region(eu.clone(), RegionSettings::default());
        assert_eq!(
            empty_region.build().err(),
            Some(InvalidPlacement::Incomplete {
                region: Some(eu),
                class: BlobClass::Part
            })
        );
        assert!(
            serde_json::from_value::<PlacementSettings>(serde_json::json!({ "store": "a" }))
                .is_err()
        );
    }

    #[test]
    fn a_draining_store_next_to_a_live_one_takes_nothing() {
        let settings = PlacementSettings {
            stores: weights(&[("old", 0), ("new", 1)]),
            ..PlacementSettings::default()
        };
        let policy = settings.build().expect("policy");
        for _ in 0..50 {
            assert_eq!(
                place(policy.as_ref(), BlobClass::Deliverable, None),
                Ok(id("new"))
            );
        }
        assert_eq!(policy.candidates(BlobClass::Part), Some(vec![id("new")]));
    }

    /// The description terrace-config publishes walks every level without tripping its depth
    /// or shape checks.
    #[cfg(feature = "describe")]
    #[test]
    fn the_settings_describe_every_level() {
        let description = terrace_describe::Description::of::<PlacementSettings>();
        let text = format!("{description:?}");
        for key in ["stores", "part", "deliverable", "regions"] {
            assert!(text.contains(key), "{key} missing from {text}");
        }
    }
}
