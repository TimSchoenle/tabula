//! Several blob stores and the policy that picks one for each new blob.
//!
//! The store a blob went to is recorded next to its key (on the part, the artifact and the
//! download grant), and every later read, sweep and purge goes to the recorded store. A placement
//! policy therefore only decides where *new* blobs go: changing it, or adding a store, never
//! strands a blob written earlier.
//!
//! Policies compose. [`Single`] puts everything in one store, [`Shards`] spreads jobs over several
//! by weight, [`ByClass`] tiers by [`BlobClass`], and [`Residency`] keeps each job in the stores of
//! its [`Region`]. Request rates per key prefix are a store's concern, not a policy's: see
//! [`KeyFanout`](crate::KeyFanout).
//!
//! Parts on local disk, volumes spread over two buckets, the second one taking twice the share of
//! the first:
//!
//! ```
//! use std::sync::Arc;
//! use tabula_core::placement::{ByClass, Shards};
//! use tabula_core::{BlobClass, JobId, PlaceRequest, Placement, Single, StoreId};
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let id = |name: &str| StoreId::new(name);
//! let buckets = Shards::new([(id("eu-a")?, 1), (id("eu-b")?, 2)])?;
//! let placement = ByClass::new(Arc::new(buckets))
//!     .with(BlobClass::Part, Arc::new(Single(id("local")?)));
//!
//! let job = JobId::new();
//! let part = placement.place(&PlaceRequest::new(BlobClass::Part, job))?;
//! assert_eq!(part.store.as_str(), "local");
//! let volume = placement.place(&PlaceRequest::new(BlobClass::Deliverable, job))?;
//! assert!(["eu-a", "eu-b"].contains(&volume.store.as_str()));
//! // Every volume of a job goes to the same bucket while the weights stay the same.
//! assert_eq!(placement.place(&PlaceRequest::new(BlobClass::Deliverable, job))?, volume);
//! # Ok(())
//! # }
//! ```

use std::collections::BTreeMap;
use std::fmt;
use std::sync::Arc;

use serde::{Deserialize, Serialize};

use crate::blob::{BlobError, BlobKey, BlobStore};
use crate::id::JobId;

#[cfg(feature = "serde")]
mod settings;

#[cfg(feature = "serde")]
pub use settings::{ClassSettings, InvalidPlacement, PlacementSettings, RegionSettings};

/// Longest accepted store id, in bytes.
const MAX_STORE_ID: usize = 64;

/// Error returned for a store id outside the accepted shape.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid store id {0:?}: 1 to 64 of [a-z0-9_-], starting with a letter or digit")]
#[non_exhaustive]
pub struct InvalidStoreId(pub String);

/// The stable name of one configured blob store, recorded with every blob written to it.
///
/// Ids are 1 to 64 bytes of `[a-z0-9_-]` and start with a letter or digit. Renaming a store in
/// configuration orphans what it holds: rows keep naming the old id, and reading them fails with
/// [`BlobError::UnknownStore`] instead of looking in the wrong place.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct StoreId(String);

impl StoreId {
    /// The id of the store that holds everything written before stores were named, and the only
    /// store of [`BlobStores::single`].
    pub const DEFAULT: &'static str = "default";

    /// Validates an id.
    ///
    /// # Errors
    /// Returns [`InvalidStoreId`] for an empty or overlong id, a character outside
    /// `[a-z0-9_-]`, or a leading `_` or `-`.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidStoreId> {
        let value = value.into();
        if is_name(&value, MAX_STORE_ID) {
            Ok(Self(value))
        } else {
            Err(InvalidStoreId(value))
        }
    }

    /// The id of the default store, [`StoreId::DEFAULT`].
    #[must_use]
    pub fn default_store() -> Self {
        Self(Self::DEFAULT.to_owned())
    }

    /// Returns the id text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Default for StoreId {
    fn default() -> Self {
        Self::default_store()
    }
}

impl TryFrom<String> for StoreId {
    type Error = InvalidStoreId;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<StoreId> for String {
    fn from(value: StoreId) -> Self {
        value.0
    }
}

impl fmt::Display for StoreId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Longest accepted region tag, in bytes.
const MAX_REGION: usize = 32;

/// Error returned for a region tag outside the accepted shape.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("invalid region {0:?}: 1 to 32 of [a-z0-9_-], starting with a letter or digit")]
#[non_exhaustive]
pub struct InvalidRegion(pub String);

/// Where a job's data must stay, such as `eu` or `us-east`, as the host tags the job.
///
/// The engine gives the tag no meaning of its own: a [`Residency`] policy maps it to the stores
/// that may hold the job's blobs. Tags are 1 to 32 bytes of `[a-z0-9_-]` and start with a letter
/// or digit.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Region(String);

impl Region {
    /// Validates a tag.
    ///
    /// # Errors
    /// Returns [`InvalidRegion`] for an empty or overlong tag, a character outside
    /// `[a-z0-9_-]`, or a leading `_` or `-`.
    pub fn new(value: impl Into<String>) -> Result<Self, InvalidRegion> {
        let value = value.into();
        if is_name(&value, MAX_REGION) {
            Ok(Self(value))
        } else {
            Err(InvalidRegion(value))
        }
    }

    /// Returns the tag text.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for Region {
    type Error = InvalidRegion;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::new(value)
    }
}

impl From<Region> for String {
    fn from(value: Region) -> Self {
        value.0
    }
}

impl fmt::Display for Region {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

/// Whether `value` is 1 to `max` bytes of `[a-z0-9_-]` starting with a letter or digit.
fn is_name(value: &str, max: usize) -> bool {
    let bytes = value.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= max
        && bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
}

/// What a blob is for, so a policy can keep, say, working parts on fast local disk and
/// deliverables in a durable bucket.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum BlobClass {
    /// A section's extracted rows, read once by assembly and then deleted.
    Part,
    /// A volume handed to the subject, kept until it expires or runs out of downloads.
    Deliverable,
}

impl BlobClass {
    /// The class's name, as used in logs and metrics.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Part => "part",
            Self::Deliverable => "deliverable",
        }
    }
}

/// What a [`Placement`] decides on.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct PlaceRequest<'a> {
    /// The kind of blob about to be written.
    pub class: BlobClass,
    /// The job writing it.
    pub job: JobId,
    /// The job's region, as the host tagged it ([`crate::NewJob::region`]).
    pub region: Option<&'a Region>,
}

impl<'a> PlaceRequest<'a> {
    /// A request for a blob of `class` written by `job`, which has no region.
    #[must_use]
    pub const fn new(class: BlobClass, job: JobId) -> Self {
        Self {
            class,
            job,
            region: None,
        }
    }

    /// The same request for a job tagged with `region`, or with none.
    #[must_use]
    pub const fn with_region(mut self, region: Option<&'a Region>) -> Self {
        self.region = region;
        self
    }
}

/// Error returned when a policy has no store that may hold a blob.
///
/// Permanent for the job: retrying places it the same way. Hosts that validate a job's region
/// before creating it, with [`BlobStores::accepts`], never see it.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum Unplaceable {
    /// The job's region has no stores, and residency forbids placing it anywhere else.
    #[error("no blob store is configured for region {0}")]
    UnknownRegion(Region),
    /// The job has no region, and the policy only places jobs that have one.
    #[error("the job has no region, and blob placement requires one")]
    NoRegion,
}

/// Where a [`Placement`] puts a new blob.
#[derive(Clone, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Location {
    /// The store the blob goes to.
    pub store: StoreId,
}

impl Location {
    /// A blob in `store`.
    #[must_use]
    pub const fn new(store: StoreId) -> Self {
        Self { store }
    }
}

/// Picks the store for each new blob.
///
/// Called on every write, so it must be cheap and must not block. It need not be stable over
/// time: the chosen store is recorded with the blob, and reads go to the recorded store.
pub trait Placement: Send + Sync + fmt::Debug {
    /// Where the blob described by `request` goes. A store the [`BlobStores`] does not hold
    /// fails the write with [`BlobError::UnknownStore`].
    ///
    /// # Errors
    /// [`Unplaceable`] when no store may hold the blob, such as a job whose region the policy
    /// has no stores for.
    fn place(&self, request: &PlaceRequest<'_>) -> Result<Location, Unplaceable>;

    /// Every store a blob of `class` may be placed in, for checks at startup such as whether
    /// each can presign URLs. `None`, the default, means any configured store.
    fn candidates(&self, class: BlobClass) -> Option<Vec<StoreId>> {
        let _ = class;
        None
    }
}

/// Every blob goes to one store.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Single(pub StoreId);

impl Placement for Single {
    fn place(&self, _request: &PlaceRequest<'_>) -> Result<Location, Unplaceable> {
        Ok(Location::new(self.0.clone()))
    }

    fn candidates(&self, _class: BlobClass) -> Option<Vec<StoreId>> {
        Some(vec![self.0.clone()])
    }
}

/// Picks a policy per [`BlobClass`], for tiers: parts on fast local disk, deliverables in a
/// durable bucket. Classes without a policy of their own use the fallback.
#[derive(Clone, Debug)]
pub struct ByClass {
    fallback: Arc<dyn Placement>,
    classes: Vec<(BlobClass, Arc<dyn Placement>)>,
}

impl ByClass {
    /// Every class placed by `fallback` until [`ByClass::with`] says otherwise.
    #[must_use]
    pub fn new(fallback: Arc<dyn Placement>) -> Self {
        Self {
            fallback,
            classes: Vec::new(),
        }
    }

    /// The same policy, placing blobs of `class` with `placement`; a later call for the same
    /// class replaces the earlier one.
    #[must_use]
    pub fn with(mut self, class: BlobClass, placement: Arc<dyn Placement>) -> Self {
        self.classes.retain(|(c, _)| *c != class);
        self.classes.push((class, placement));
        self
    }
}

impl Placement for ByClass {
    fn place(&self, request: &PlaceRequest<'_>) -> Result<Location, Unplaceable> {
        self.classes
            .iter()
            .find(|(class, _)| *class == request.class)
            .map_or(&self.fallback, |(_, placement)| placement)
            .place(request)
    }

    fn candidates(&self, class: BlobClass) -> Option<Vec<StoreId>> {
        self.classes
            .iter()
            .find(|(c, _)| *c == class)
            .map_or(&self.fallback, |(_, placement)| placement)
            .candidates(class)
    }
}

/// Spreads jobs over several stores by weighted rendezvous hashing of the job id.
///
/// While the weights stay the same, every blob of a job lands in the same store, a store's share
/// of new jobs follows its weight, and adding or reweighting a store moves only the share of new jobs it gains or loses. Nothing
/// is ever rebalanced: recorded blobs stay where they are. Weight 0 drains a store: it takes no
/// new blobs, and its recorded ones are still read, swept and purged there.
///
/// The hash is the standard library's `DefaultHasher`, so a Rust release may change which store
/// a job maps to; that moves only new jobs, never recorded blobs.
#[derive(Clone, Debug)]
pub struct Shards {
    stores: Vec<(StoreId, u32)>,
}

impl Shards {
    /// Shards over `stores`, each with its weight.
    ///
    /// # Errors
    /// [`InvalidStores::Duplicate`] when an id is given twice, [`InvalidStores::Empty`] when no
    /// store has a weight above 0.
    pub fn new(stores: impl IntoIterator<Item = (StoreId, u32)>) -> Result<Self, InvalidStores> {
        let mut seen = Vec::<(StoreId, u32)>::new();
        for (id, weight) in stores {
            if seen.iter().any(|(s, _)| *s == id) {
                return Err(InvalidStores::Duplicate(id));
            }
            seen.push((id, weight));
        }
        if seen.iter().all(|(_, weight)| *weight == 0) {
            return Err(InvalidStores::Empty);
        }
        Ok(Self { stores: seen })
    }

    /// Shards over `stores` with equal weights.
    ///
    /// # Errors
    /// As [`Shards::new`].
    pub fn even(stores: impl IntoIterator<Item = StoreId>) -> Result<Self, InvalidStores> {
        Self::new(stores.into_iter().map(|id| (id, 1)))
    }
}

/// The weighted rendezvous score of `store` for `job`: `weight / -ln(u)`, with `u` in `(0, 1)`
/// drawn from a hash of both. The highest score wins.
fn score(store: &StoreId, weight: u32, job: JobId) -> f64 {
    use std::hash::{Hash as _, Hasher as _};

    let mut hasher = std::hash::DefaultHasher::new();
    store.as_str().hash(&mut hasher);
    job.as_uuid().as_bytes().hash(&mut hasher);
    // The top 53 bits as a fraction, shifted off 0 so the logarithm is finite.
    #[expect(
        clippy::cast_precision_loss,
        reason = "53 bits fit an f64 mantissa exactly"
    )]
    let unit = ((hasher.finish() >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
    f64::from(weight) / -unit.ln()
}

impl Placement for Shards {
    fn place(&self, request: &PlaceRequest<'_>) -> Result<Location, Unplaceable> {
        let mut best: Option<(&StoreId, f64)> = None;
        for (id, weight) in &self.stores {
            if *weight == 0 {
                continue;
            }
            let score = score(id, *weight, request.job);
            if best.is_none_or(|(_, top)| score > top) {
                best = Some((id, score));
            }
        }
        // `new` refuses a set without a positive weight, so there is always a winner.
        let store = best.map_or_else(StoreId::default_store, |(id, _)| id.clone());
        Ok(Location::new(store))
    }

    /// The stores with a weight above 0: a drained store takes no new blobs.
    fn candidates(&self, _class: BlobClass) -> Option<Vec<StoreId>> {
        Some(
            self.stores
                .iter()
                .filter(|(_, weight)| *weight > 0)
                .map(|(id, _)| id.clone())
                .collect(),
        )
    }
}

/// Keeps each job's blobs in the stores of its [`Region`], for data residency: an `eu` job's
/// exports never leave the `eu` buckets.
///
/// A job tagged with a region the policy has no entry for is refused with
/// [`Unplaceable::UnknownRegion`], never sent to the fallback: a typo in configuration must not
/// move a subject's data out of its region. Jobs without a region use the fallback, and are
/// refused with [`Unplaceable::NoRegion`] when there is none.
#[derive(Clone, Debug, Default)]
pub struct Residency {
    regions: BTreeMap<Region, Arc<dyn Placement>>,
    fallback: Option<Arc<dyn Placement>>,
}

impl Residency {
    /// No region placed yet, and no fallback: every job is refused until
    /// [`Residency::region`] or [`Residency::with_fallback`] says otherwise.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// The same policy, placing jobs of `region` with `placement`; a later call for the same
    /// region replaces the earlier one.
    #[must_use]
    pub fn region(mut self, region: Region, placement: Arc<dyn Placement>) -> Self {
        self.regions.insert(region, placement);
        self
    }

    /// The same policy, placing jobs without a region with `placement`.
    #[must_use]
    pub fn with_fallback(mut self, placement: Arc<dyn Placement>) -> Self {
        self.fallback = Some(placement);
        self
    }

    /// The policy for jobs of `region`, or for jobs without one.
    fn policy(&self, region: Option<&Region>) -> Result<&Arc<dyn Placement>, Unplaceable> {
        match region {
            Some(region) => self
                .regions
                .get(region)
                .ok_or_else(|| Unplaceable::UnknownRegion(region.clone())),
            None => self.fallback.as_ref().ok_or(Unplaceable::NoRegion),
        }
    }
}

impl Placement for Residency {
    fn place(&self, request: &PlaceRequest<'_>) -> Result<Location, Unplaceable> {
        self.policy(request.region)?.place(request)
    }

    /// Every store any region, or the fallback, may place a blob of `class` in; `None` when one
    /// of them does not say.
    fn candidates(&self, class: BlobClass) -> Option<Vec<StoreId>> {
        let mut all = Vec::new();
        for policy in self.regions.values().chain(self.fallback.as_ref()) {
            for id in policy.candidates(class)? {
                if !all.contains(&id) {
                    all.push(id);
                }
            }
        }
        Some(all)
    }
}

/// Error returned for a set of stores [`BlobStores::new`] refuses.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InvalidStores {
    /// No store was given, or none that may take new blobs.
    #[error("at least one blob store is required")]
    Empty,
    /// Two stores share an id.
    #[error("blob store id {0} is given twice")]
    Duplicate(StoreId),
    /// One store object is given under two ids.
    #[error("blob stores {0} and {1} are the same store")]
    Shared(StoreId, StoreId),
}

/// The configured blob stores by id, and the policy that places new blobs among them.
///
/// Cheap to clone: the stores and the policy are shared.
#[derive(Clone)]
pub struct BlobStores {
    stores: Arc<BTreeMap<StoreId, Arc<dyn BlobStore>>>,
    placement: Arc<dyn Placement>,
}

impl BlobStores {
    /// One store, under [`StoreId::DEFAULT`], that every blob goes to.
    #[must_use]
    pub fn single(store: Arc<dyn BlobStore>) -> Self {
        let id = StoreId::default_store();
        Self {
            stores: Arc::new(BTreeMap::from([(id.clone(), store)])),
            placement: Arc::new(Single(id)),
        }
    }

    /// The given stores, placed by `placement`.
    ///
    /// Keep every store that still holds blobs configured, even once the policy stops choosing
    /// it: recorded blobs are read, swept and purged in their own store.
    ///
    /// Stores must not overlap: two ids over the same bucket and prefix (or nested prefixes)
    /// would each see the other's blobs as unrecorded, and the orphan pass of one would delete
    /// the other's live blobs. The same store object given twice is refused; two clients built
    /// for the same location cannot be told apart here and are the caller's to avoid.
    ///
    /// # Errors
    /// [`InvalidStores`] when `stores` is empty, names an id twice, or gives one store object
    /// under two ids.
    pub fn new(
        stores: impl IntoIterator<Item = (StoreId, Arc<dyn BlobStore>)>,
        placement: Arc<dyn Placement>,
    ) -> Result<Self, InvalidStores> {
        let mut map: BTreeMap<StoreId, Arc<dyn BlobStore>> = BTreeMap::new();
        for (id, store) in stores {
            if map.contains_key(&id) {
                return Err(InvalidStores::Duplicate(id));
            }
            if let Some((other, _)) = map.iter().find(|(_, s)| Arc::ptr_eq(s, &store)) {
                return Err(InvalidStores::Shared(other.clone(), id));
            }
            map.insert(id, store);
        }
        if map.is_empty() {
            return Err(InvalidStores::Empty);
        }
        Ok(Self {
            stores: Arc::new(map),
            placement,
        })
    }

    /// The store recorded as `id`.
    ///
    /// # Errors
    /// [`BlobError::UnknownStore`] when no store has that id.
    pub fn get(&self, id: &StoreId) -> Result<&dyn BlobStore, BlobError> {
        self.stores
            .get(id)
            .map(AsRef::as_ref)
            .ok_or_else(|| BlobError::UnknownStore(id.as_str().to_owned()))
    }

    /// The store recorded under the id text `id`, as a store row holds it.
    ///
    /// # Errors
    /// [`BlobError::UnknownStore`] when no store has that id, valid or not.
    pub fn get_str(&self, id: &str) -> Result<&dyn BlobStore, BlobError> {
        let id = StoreId::new(id).map_err(|e| BlobError::UnknownStore(e.0))?;
        self.get(&id)
    }

    /// The store a new blob described by `request` goes to, and its id to record.
    ///
    /// # Errors
    /// [`BlobError::Unplaceable`] when the policy has no store for the blob, such as for a job
    /// whose region it does not know; [`BlobError::UnknownStore`] when it picks a store that is
    /// not configured.
    pub fn place(
        &self,
        request: &PlaceRequest<'_>,
    ) -> Result<(StoreId, &dyn BlobStore), BlobError> {
        let Location { store } = self.placement.place(request)?;
        let target = self.get(&store)?;
        Ok((store, target))
    }

    /// Whether a job tagged with `region` (or with none) can be placed, for a host to check
    /// before it creates the job: a job its policy refuses fails when it first writes a blob.
    ///
    /// # Errors
    /// As [`place`](Self::place), for every class of blob the job may write.
    pub fn accepts(&self, region: Option<&Region>) -> Result<(), BlobError> {
        let job = JobId::new();
        for class in [BlobClass::Part, BlobClass::Deliverable] {
            self.place(&PlaceRequest::new(class, job).with_region(region))?;
        }
        Ok(())
    }

    /// The stores a new blob of `class` may go to, by the policy's
    /// [`candidates`](Placement::candidates); every store when the policy does not say.
    ///
    /// # Errors
    /// [`BlobError::UnknownStore`] when the policy names a store that is not configured.
    pub fn candidates(
        &self,
        class: BlobClass,
    ) -> Result<Vec<(StoreId, &dyn BlobStore)>, BlobError> {
        match self.placement.candidates(class) {
            Some(ids) => ids
                .into_iter()
                .map(|id| self.get(&id).map(|store| (id, store)))
                .collect(),
            None => Ok(self.iter().map(|(id, store)| (id.clone(), store)).collect()),
        }
    }

    /// Every store, in id order. Sweeps that cover a whole job visit each.
    pub fn iter(&self) -> impl Iterator<Item = (&StoreId, &dyn BlobStore)> {
        self.stores.iter().map(|(id, store)| (id, store.as_ref()))
    }

    /// [`BlobStore::delete_prefix`] in every store, for prefixes that cover a whole job or claim:
    /// its blobs may have been placed in any of them. Returns how many were removed in all.
    ///
    /// # Errors
    /// The first failure, after every other store was still attempted.
    pub async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
        let mut removed = 0u64;
        let mut first_error = None;
        for store in self.stores.values() {
            match store.delete_prefix(prefix).await {
                Ok(count) => removed = removed.saturating_add(count),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(removed), Err)
    }

    /// [`BlobStore::sweep_temporaries`] in every store. Returns how much was removed in all.
    ///
    /// # Errors
    /// The first failure, after every other store was still attempted.
    pub async fn sweep_temporaries(&self, max_age: std::time::Duration) -> Result<u64, BlobError> {
        let mut removed = 0u64;
        let mut first_error = None;
        for store in self.stores.values() {
            match store.sweep_temporaries(max_age).await {
                Ok(count) => removed = removed.saturating_add(count),
                Err(error) => {
                    first_error.get_or_insert(error);
                }
            }
        }
        first_error.map_or(Ok(removed), Err)
    }
}

impl fmt::Debug for BlobStores {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BlobStores")
            .field("stores", &self.stores.keys().collect::<Vec<_>>())
            .field("placement", &self.placement)
            .finish()
    }
}

impl From<Arc<dyn BlobStore>> for BlobStores {
    fn from(store: Arc<dyn BlobStore>) -> Self {
        Self::single(store)
    }
}

impl<S: BlobStore + 'static> From<Arc<S>> for BlobStores {
    fn from(store: Arc<S>) -> Self {
        Self::single(store)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn store_ids_are_lowercase_names() {
        for good in ["default", "eu-1", "fast_disk", "0"] {
            assert!(StoreId::new(good).is_ok(), "{good:?} must be accepted");
        }
        let long = "a".repeat(65);
        for bad in ["", "-a", "_a", "Eu", "a/b", "a.b", "a b", long.as_str()] {
            assert!(StoreId::new(bad).is_err(), "{bad:?} must be rejected");
        }
        assert_eq!(StoreId::default().as_str(), StoreId::DEFAULT);
    }

    #[test]
    fn a_store_id_round_trips_through_serde() {
        let id = StoreId::new("eu-1").expect("id");
        let json = serde_json::to_string(&id).expect("serialize");
        assert_eq!(json, "\"eu-1\"");
        assert_eq!(serde_json::from_str::<StoreId>(&json).expect("parse"), id);
        assert!(serde_json::from_str::<StoreId>("\"Bad\"").is_err());
    }

    /// Pins what a startup check sees: each policy names the stores a class can land in, a
    /// drained shard among none of them, and a policy that does not say covers every store.
    #[test]
    fn candidates_follow_the_policy() {
        let id = |s: &str| StoreId::new(s).expect("id");
        let shards = Shards::new([(id("a"), 1), (id("b"), 0)]).expect("shards");
        assert_eq!(shards.candidates(BlobClass::Part), Some(vec![id("a")]));
        let by_class = ByClass::new(Arc::new(Single(id("fast"))))
            .with(BlobClass::Deliverable, Arc::new(shards));
        assert_eq!(by_class.candidates(BlobClass::Part), Some(vec![id("fast")]));
        assert_eq!(
            by_class.candidates(BlobClass::Deliverable),
            Some(vec![id("a")])
        );
        assert_eq!(Opaque.candidates(BlobClass::Part), None);
    }

    /// A policy that keeps its choices to itself.
    #[derive(Debug)]
    struct Opaque;

    impl Placement for Opaque {
        fn place(&self, _request: &PlaceRequest<'_>) -> Result<Location, Unplaceable> {
            Ok(Location::new(StoreId::default_store()))
        }
    }

    fn job(n: u128) -> JobId {
        JobId::from_uuid(uuid::Uuid::from_u128(n))
    }

    #[test]
    fn shards_keep_a_job_in_one_store_and_follow_the_weights() {
        let (a, b) = (
            StoreId::new("a").expect("id"),
            StoreId::new("b").expect("id"),
        );
        let shards = Shards::new([(a.clone(), 3), (b.clone(), 1)]).expect("shards");
        let place = |n, class| {
            shards
                .place(&PlaceRequest::new(class, job(n)))
                .expect("placed")
                .store
        };
        let mut in_a = 0;
        for n in 0..4000 {
            let store = place(n, BlobClass::Part);
            assert_eq!(
                store,
                place(n, BlobClass::Deliverable),
                "one job, one store"
            );
            if store == a {
                in_a += 1;
            }
        }
        assert!(
            (2700..=3300).contains(&in_a),
            "{in_a} of 4000 jobs in the weight-3 store"
        );
    }

    #[test]
    fn adding_a_shard_moves_only_jobs_to_it() {
        let ids: Vec<StoreId> = ["a", "b", "c"]
            .iter()
            .map(|id| StoreId::new(*id).expect("id"))
            .collect();
        let before = Shards::even(ids[..2].to_vec()).expect("shards");
        let after = Shards::even(ids.clone()).expect("shards");
        for n in 0..2000 {
            let request = PlaceRequest::new(BlobClass::Part, job(n));
            let (old, new) = (
                before.place(&request).expect("placed").store,
                after.place(&request).expect("placed").store,
            );
            assert!(
                new == old || new == ids[2],
                "job {n} moved from {old} to {new}"
            );
        }
    }

    #[test]
    fn a_drained_shard_takes_nothing_and_an_all_drained_set_is_refused() {
        let (a, b) = (
            StoreId::new("a").expect("id"),
            StoreId::new("b").expect("id"),
        );
        let shards = Shards::new([(a.clone(), 0), (b.clone(), 1)]).expect("shards");
        for n in 0..200 {
            assert_eq!(
                shards
                    .place(&PlaceRequest::new(BlobClass::Part, job(n)))
                    .expect("placed")
                    .store,
                b
            );
        }
        assert_eq!(
            Shards::new([(a.clone(), 0)]).err(),
            Some(InvalidStores::Empty)
        );
        assert_eq!(
            Shards::new([(a.clone(), 1), (a.clone(), 2)]).err(),
            Some(InvalidStores::Duplicate(a))
        );
    }

    #[test]
    fn by_class_routes_each_class_and_falls_back() {
        let id = |s: &str| StoreId::new(s).expect("id");
        let tiers = ByClass::new(Arc::new(Single(id("disk"))))
            .with(BlobClass::Deliverable, Arc::new(Single(id("old"))))
            .with(BlobClass::Deliverable, Arc::new(Single(id("bucket"))));
        let place = |class| {
            tiers
                .place(&PlaceRequest::new(class, job(1)))
                .expect("placed")
                .store
        };
        assert_eq!(place(BlobClass::Part), id("disk"));
        assert_eq!(place(BlobClass::Deliverable), id("bucket"));
    }

    #[test]
    fn regions_are_lowercase_tags() {
        for good in ["eu", "us-east", "ap_1", "0"] {
            assert!(Region::new(good).is_ok(), "{good:?} must be accepted");
        }
        let long = "a".repeat(33);
        for bad in ["", "-eu", "EU", "eu/1", "eu.1", long.as_str()] {
            assert!(Region::new(bad).is_err(), "{bad:?} must be rejected");
        }
        let eu = Region::new("eu").expect("region");
        assert_eq!(serde_json::to_string(&eu).expect("serialize"), "\"eu\"");
        assert!(serde_json::from_str::<Region>("\"EU\"").is_err());
    }

    /// Pins residency: each region stays in its own stores, a region-less job takes the
    /// fallback, and a region the policy does not know is refused rather than sent elsewhere.
    #[test]
    fn residency_keeps_a_region_in_its_stores_and_refuses_unknown_ones() {
        let id = |s: &str| StoreId::new(s).expect("id");
        let (eu, us, mars) = (
            Region::new("eu").expect("region"),
            Region::new("us").expect("region"),
            Region::new("mars").expect("region"),
        );
        let eu_shards = Shards::even([id("eu-a"), id("eu-b")]).expect("shards");
        let residency = Residency::new()
            .region(eu.clone(), Arc::new(eu_shards))
            .region(us.clone(), Arc::new(Single(id("us-1"))));
        let place = |n, region| {
            residency.place(&PlaceRequest::new(BlobClass::Deliverable, job(n)).with_region(region))
        };
        for n in 0..200 {
            let store = place(n, Some(&eu)).expect("placed").store;
            assert!([id("eu-a"), id("eu-b")].contains(&store), "{store}");
            assert_eq!(place(n, Some(&us)).expect("placed").store, id("us-1"));
        }
        assert_eq!(
            place(1, Some(&mars)),
            Err(Unplaceable::UnknownRegion(mars.clone()))
        );
        assert_eq!(place(1, None), Err(Unplaceable::NoRegion));

        let residency = residency.with_fallback(Arc::new(Single(id("default"))));
        let place = |region| {
            residency.place(&PlaceRequest::new(BlobClass::Part, job(1)).with_region(region))
        };
        assert_eq!(place(None).expect("placed").store, id("default"));
        assert_eq!(place(Some(&mars)), Err(Unplaceable::UnknownRegion(mars)));
        assert_eq!(
            residency.candidates(BlobClass::Part),
            Some(vec![id("eu-a"), id("eu-b"), id("us-1"), id("default")])
        );
    }
}
