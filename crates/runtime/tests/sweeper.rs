//! The expiry sweeper over the Postgres store and the file system. Needs Docker.
#![cfg(feature = "integration")]

#[path = "../../store-pg/tests/support/mod.rs"]
mod support;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use futures::{StreamExt as _, stream};
use sqlx::PgPool;
use tabula_blob::FsBlobStore;
use tabula_core::{
    BlobError, BlobKey, BlobMeta, BlobStore, ByteStream, Clock, KeyStream, PurgeClaim, PurgeReason,
};
use tabula_runtime::{PurgeAudit, SweepReport, Sweeper, SweeperConfig};
use tabula_store_pg::{PgJobStore, PgStoreConfig};
use time::OffsetDateTime;
use uuid::Uuid;

struct FixedClock(OffsetDateTime);

impl Clock for FixedClock {
    fn now(&self) -> OffsetDateTime {
        self.0
    }
}

#[derive(Default)]
struct Recorder(Mutex<Vec<(u32, PurgeReason)>>);

#[async_trait]
impl PurgeAudit for Recorder {
    async fn purged(&self, purge: &PurgeClaim) {
        self.0
            .lock()
            .expect("lock")
            .push((purge.volume, purge.reason));
    }
}

/// Fails every delete of a key that ends in `stuck`, and, when `unreadable` is set, lists an
/// unreadable entry first.
struct Faulty {
    inner: Arc<FsBlobStore>,
    unreadable: bool,
}

#[async_trait]
impl BlobStore for Faulty {
    async fn put_stream(&self, key: &BlobKey, body: ByteStream) -> Result<BlobMeta, BlobError> {
        self.inner.put_stream(key, body).await
    }
    async fn get_stream(&self, key: &BlobKey) -> Result<ByteStream, BlobError> {
        self.inner.get_stream(key).await
    }
    async fn head(&self, key: &BlobKey) -> Result<Option<BlobMeta>, BlobError> {
        self.inner.head(key).await
    }
    async fn delete(&self, key: &BlobKey) -> Result<(), BlobError> {
        if key.as_str().ends_with("stuck") {
            return Err(std::io::Error::other("stuck").into());
        }
        self.inner.delete(key).await
    }
    async fn list_before(
        &self,
        prefix: &BlobKey,
        cutoff: OffsetDateTime,
    ) -> Result<KeyStream, BlobError> {
        let listed = self.inner.list_before(prefix, cutoff).await?;
        if !self.unreadable {
            return Ok(listed);
        }
        let unreadable = stream::iter([Err(std::io::Error::other("unreadable"))]);
        Ok(Box::pin(unreadable.chain(listed)))
    }
    async fn delete_prefix(&self, prefix: &BlobKey) -> Result<u64, BlobError> {
        self.inner.delete_prefix(prefix).await
    }
}

struct Rig {
    pool: PgPool,
    dir: PathBuf,
    blobs: Arc<FsBlobStore>,
    audit: Arc<Recorder>,
    job: Uuid,
    now: OffsetDateTime,
}

impl Drop for Rig {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.dir);
    }
}

impl Rig {
    async fn new() -> Self {
        let pool = support::fresh_pool().await;
        let dir = std::env::temp_dir().join(format!("tabula-sweeper-test-{}", Uuid::new_v4()));
        let blobs = Arc::new(FsBlobStore::new(&dir).expect("blobs"));
        let job = Uuid::now_v7();
        sqlx::query(
            "INSERT INTO tabula.jobs (id, kind, external_ref, status, as_of, singleton_class,
                                   max_attempts, finished_at, tenant_id)
             VALUES ($1, 'export', 'r', 'succeeded', now(), 'control', 3, now(), 'default')",
        )
        .bind(job)
        .execute(&pool)
        .await
        .expect("job");
        Self {
            pool,
            dir,
            blobs,
            audit: Arc::default(),
            job,
            now: OffsetDateTime::now_utc(),
        }
    }

    fn key(&self, name: &str) -> String {
        format!("jobs/{}/archive/{name}", self.job)
    }

    async fn put(&self, name: &str) {
        let body: ByteStream = Box::pin(stream::iter([Ok(bytes::Bytes::from_static(b"x"))]));
        let key = BlobKey::new(self.key(name)).expect("key");
        self.blobs.put_stream(&key, body).await.expect("put");
    }

    async fn exists(&self, name: &str) -> bool {
        let key = BlobKey::new(self.key(name)).expect("key");
        self.blobs.head(&key).await.expect("head").is_some()
    }

    /// Stores a volume that expires `expires` from now and has `downloads` of 2 used, the last
    /// `last_download` ago.
    async fn volume(
        &self,
        volume: i32,
        expires: time::Duration,
        downloads: i32,
        last_download: time::Duration,
    ) {
        let name = format!("v{volume}");
        self.put(&name).await;
        sqlx::query(
            "INSERT INTO tabula.artifacts (id, job_id, volume, blob_key, wrapped_key, key_id, sha256,
                                        bytes, created_at, expires_at, max_downloads, downloads,
                                        last_download_at, tenant_id)
             VALUES ($1, $2, $3, $4, '\\x01', 'k', repeat('a', 64), 1, now(), $5, 2, $6, $7,
                     'default')",
        )
        .bind(Uuid::now_v7())
        .bind(self.job)
        .bind(volume)
        .bind(self.key(&name))
        .bind(self.now + expires)
        .bind(downloads)
        .bind(self.now - last_download)
        .execute(&self.pool)
        .await
        .expect("artifact");
    }

    /// A sweeper whose clock reads `ahead` past now; the blobs themselves are fresh.
    fn sweeper(&self, ahead: time::Duration) -> Sweeper {
        self.sweeper_over(Arc::clone(&self.blobs) as Arc<dyn BlobStore>, ahead)
    }

    fn sweeper_over(&self, blobs: Arc<dyn BlobStore>, ahead: time::Duration) -> Sweeper {
        self.sweeper_with(blobs, ahead, Self::config())
    }

    fn config() -> SweeperConfig {
        SweeperConfig::new(Duration::from_secs(60), Duration::from_hours(24))
    }

    fn sweeper_with(
        &self,
        blobs: Arc<dyn BlobStore>,
        ahead: time::Duration,
        config: SweeperConfig,
    ) -> Sweeper {
        let store = PgJobStore::new(self.pool.clone(), PgStoreConfig::default());
        Sweeper::new(
            Arc::new(store),
            blobs,
            Arc::clone(&self.audit) as Arc<dyn PurgeAudit>,
            Arc::new(FixedClock(self.now + ahead)),
            config,
        )
    }

    fn audited(&self) -> Vec<(u32, PurgeReason)> {
        let mut audited = self.audit.0.lock().expect("lock").clone();
        audited.sort_by_key(|(volume, _)| *volume);
        audited
    }
}

#[tokio::test]
async fn expired_and_exhausted_artifacts_are_purged() {
    let rig = Rig::new().await;
    let (hour, second) = (time::Duration::HOUR, time::Duration::SECOND);
    rig.volume(1, -second, 0, hour).await;
    rig.volume(2, hour, 2, hour).await;
    rig.volume(3, hour, 1, hour).await;
    // Exhausted a moment ago: its reader may not have opened the blob yet.
    rig.volume(4, hour, 2, second).await;

    let swept = rig.sweeper(time::Duration::ZERO).sweep_once().await;
    assert_eq!(
        swept.expect("sweep"),
        SweepReport {
            purged: 2,
            orphans: 0,
            jobs_pruned: 0
        }
    );
    assert_eq!(
        rig.audited(),
        [(1, PurgeReason::Expired), (2, PurgeReason::Exhausted)]
    );
    for (name, kept) in [("v1", false), ("v2", false), ("v3", true), ("v4", true)] {
        assert_eq!(rig.exists(name).await, kept, "{name}");
    }
    let unkeyed: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM tabula.artifacts
         WHERE purged_at IS NOT NULL AND wrapped_key IS NULL AND blob_deleted_at IS NOT NULL",
    )
    .fetch_one(&rig.pool)
    .await
    .expect("count");
    assert_eq!(unkeyed, 2);
}

/// A job past its retention goes with its artifacts once its blobs are swept and its volumes
/// purged, in the same pass that purges the last of them; without a retention it stays.
#[tokio::test]
async fn a_job_past_its_retention_is_pruned_once_its_blobs_are_gone() {
    let rig = Rig::new().await;
    rig.volume(1, time::Duration::HOUR, 0, time::Duration::ZERO)
        .await;
    let retained = Rig::config().with_job_retention(Duration::from_hours(24));
    let blobs = || Arc::clone(&rig.blobs) as Arc<dyn BlobStore>;
    let jobs = || async {
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM tabula.jobs")
            .fetch_one(&rig.pool)
            .await
            .expect("count")
    };

    let unswept = rig.sweeper_with(blobs(), time::Duration::days(2), retained);
    let swept = unswept.sweep_once().await.expect("sweep");
    assert_eq!(
        (swept.purged, swept.jobs_pruned),
        (1, 0),
        "blob sweeps not done"
    );
    assert_eq!(jobs().await, 1);

    sqlx::query("UPDATE tabula.jobs SET blob_sweeps = 2")
        .execute(&rig.pool)
        .await
        .expect("sweeps");
    let kept = rig.sweeper(time::Duration::days(2)).sweep_once().await;
    assert_eq!(
        kept.expect("sweep").jobs_pruned,
        0,
        "no retention keeps every job"
    );
    let early = rig.sweeper_with(blobs(), time::Duration::hours(23), retained);
    assert_eq!(early.sweep_once().await.expect("sweep").jobs_pruned, 0);
    assert_eq!(jobs().await, 1);

    let due = rig.sweeper_with(blobs(), time::Duration::days(2), retained);
    assert_eq!(due.sweep_once().await.expect("sweep").jobs_pruned, 1);
    assert_eq!(jobs().await, 0);
    let artifacts: i64 = sqlx::query_scalar("SELECT count(*) FROM tabula.artifacts")
        .fetch_one(&rig.pool)
        .await
        .expect("count");
    assert_eq!(artifacts, 0, "the artifacts go with their job");
}

/// Pins a blob deleted while its job could still record it, or left forever after a crash: only
/// an unreferenced blob past the grace period goes.
#[tokio::test]
async fn orphans_are_deleted_past_the_grace_period_only() {
    let rig = Rig::new().await;
    rig.put("stray").await;
    let month = time::Duration::days(30);
    rig.volume(1, month, 0, time::Duration::ZERO).await;

    let young = rig.sweeper(time::Duration::hours(23)).sweep_once().await;
    assert_eq!(young.expect("sweep"), SweepReport::default());
    assert!(rig.exists("stray").await);

    let old = rig.sweeper(time::Duration::hours(25)).sweep_once().await;
    assert_eq!(
        old.expect("sweep"),
        SweepReport {
            purged: 0,
            orphans: 1,
            jobs_pruned: 0
        }
    );
    assert!(!rig.exists("stray").await);
    assert!(rig.exists("v1").await, "a recorded blob is not an orphan");
}

/// Pins one bad entry that shields every orphan listed after it, on every pass: personal data that
/// is never deleted. Run with and without a listing error, so the failed delete alone must still
/// be reported, not only the listing error beside it.
#[tokio::test]
async fn a_blob_that_cannot_be_deleted_does_not_stop_the_orphan_pass() {
    for unreadable in [false, true] {
        let rig = Rig::new().await;
        for name in ["a", "b-stuck", "c"] {
            rig.put(name).await;
        }
        let faulty = Arc::new(Faulty {
            inner: Arc::clone(&rig.blobs),
            unreadable,
        });
        let swept = rig
            .sweeper_over(faulty, time::Duration::hours(25))
            .sweep_once()
            .await;
        let err = swept.expect_err("the failure is still reported");
        if !unreadable {
            assert!(err.to_string().contains("stuck"), "{err}");
        }
        for (name, kept) in [("a", false), ("b-stuck", true), ("c", false)] {
            assert_eq!(
                rig.exists(name).await,
                kept,
                "{name} (unreadable: {unreadable})"
            );
        }
    }
}

/// Pins a purge audited twice: with several replicas sweeping at once, each artifact is purged
/// and audited by exactly one, and none of them fails.
#[tokio::test]
async fn concurrent_sweepers_purge_each_artifact_once() {
    let rig = Rig::new().await;
    for volume in 1..=40 {
        rig.volume(volume, -time::Duration::SECOND, 0, time::Duration::ZERO)
            .await;
    }
    rig.put("stray").await;
    let sweepers: Vec<Sweeper> = (0..4)
        .map(|_| rig.sweeper(time::Duration::hours(25)))
        .collect();
    let passes = futures::future::join_all(sweepers.iter().map(Sweeper::sweep_once)).await;
    let mut total = SweepReport::default();
    for pass in passes {
        let pass = pass.expect("no sweeper fails");
        total.purged += pass.purged;
        total.orphans += pass.orphans;
    }
    assert_eq!(total.purged, 40);
    assert_eq!(total.orphans, 1);
    let volumes: Vec<u32> = rig.audited().iter().map(|(volume, _)| *volume).collect();
    assert_eq!(volumes, (1..=40).collect::<Vec<u32>>());
}
