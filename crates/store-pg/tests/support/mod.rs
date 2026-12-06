//! Test harness: one reused Postgres container (or the server `TABULA_TEST_DATABASE_URL` names,
//! without a database path), one fresh migrated database per test.
//!
//! Also compiled into `tabula-runtime`'s integration tests by path, so keep it free of anything
//! specific to this crate's tests.

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use sqlx::postgres::PgPoolOptions;
use sqlx::{Connection as _, PgConnection, PgPool};
use testcontainers::runners::AsyncRunner;
use testcontainers::{ContainerAsync, ImageExt as _, ReuseDirective};
use testcontainers_modules::postgres::Postgres;
use tokio::sync::OnceCell;
use uuid::Uuid;

const IMAGE: &str = "pgvector/pgvector";
const TAG: &str = "pg18";
/// Shared memory, where Postgres keeps the statistics of every database: Docker's 64 MB is full
/// after about a thousand, and then no connection succeeds, not even the sweep's.
const SHM_BYTES: u64 = 512 * 1024 * 1024;
// Not the host harness's container: the two suites must not sweep each other's databases.
const CONTAINER: &str = "tabula-test-postgres-pg18";
const DB_PREFIX: &str = "tabula_test_";
// Reused containers keep every database ever created; older ones are left by exited binaries.
const STALE_AFTER: Duration = Duration::from_secs(3600);

struct Shared {
    _container: Option<ContainerAsync<Postgres>>,
    base_url: String,
}

static PG: OnceCell<Shared> = OnceCell::const_new();

fn unix_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

async fn shared() -> &'static Shared {
    PG.get_or_init(|| async {
        // A server the caller runs, such as a CI service container: one shared by every test
        // process, so no process races another to create the container (nextest runs each test
        // in its own process). Give it at least 512 MB of shared memory, as below.
        if let Ok(base_url) = std::env::var("TABULA_TEST_DATABASE_URL") {
            sweep(&base_url).await;
            return Shared {
                _container: None,
                base_url,
            };
        }
        // A stopped container of the same name blocks both reuse and creation, so start it
        // first; the command fails harmlessly when no such container exists. Two test binaries
        // starting cold both try to create it, and the loser fails on the taken name; by its
        // retry the winner's container exists and is reused.
        let mut attempt = 0;
        let container = loop {
            let _ = tokio::task::spawn_blocking(|| {
                std::process::Command::new("docker")
                    .args(["start", CONTAINER])
                    .stdout(std::process::Stdio::null())
                    .stderr(std::process::Stdio::null())
                    .status()
            })
            .await;
            let started = Postgres::default()
                .with_name(IMAGE)
                .with_tag(TAG)
                .with_container_name(CONTAINER)
                .with_shm_size(SHM_BYTES)
                .with_reuse(ReuseDirective::Always)
                .start()
                .await;
            attempt += 1;
            match started {
                Ok(container) => break container,
                Err(err) if attempt < 5 => {
                    eprintln!("postgres container start failed ({err}); retrying");
                    tokio::time::sleep(Duration::from_secs(2)).await;
                }
                Err(err) => panic!("start postgres container (is Docker running?): {err}"),
            }
        };
        let host = container.get_host().await.expect("host").to_string();
        // `localhost` tries `::1` first on Windows and stalls on the IPv4-only mapping.
        let host = if host == "localhost" {
            "127.0.0.1".to_owned()
        } else {
            host
        };
        let port = container.get_host_port_ipv4(5432).await.expect("port");
        let base_url = format!("postgres://postgres:postgres@{host}:{port}");
        sweep(&base_url).await;
        Shared {
            _container: Some(container),
            base_url,
        }
    })
    .await
}

/// The creation time of a database this harness named (`<prefix><secs>_<uuid simple>`), and
/// `None` for any other name, so the sweep never drops a database it did not create.
fn harness_created_at(name: &str) -> Option<u64> {
    let (secs, id) = name.strip_prefix(DB_PREFIX)?.split_once('_')?;
    let generated = !secs.is_empty()
        && secs.bytes().all(|b| b.is_ascii_digit())
        && id.len() == 32
        && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
    if generated { secs.parse().ok() } else { None }
}

async fn sweep(base_url: &str) {
    let Ok(mut admin) = PgConnection::connect(&format!("{base_url}/postgres")).await else {
        return;
    };
    let rows: Vec<(String,)> = sqlx::query_as("SELECT datname FROM pg_database")
        .fetch_all(&mut admin)
        .await
        .unwrap_or_default();
    let now = unix_secs();
    for (name,) in rows {
        let Some(created) = harness_created_at(&name) else {
            continue;
        };
        if now.saturating_sub(created) < STALE_AFTER.as_secs() {
            continue;
        }
        // The name came from `pg_database` and matched our prefix; DROP cannot bind parameters.
        let sql = format!("DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)");
        let _ = sqlx::query(sqlx::AssertSqlSafe(sql))
            .execute(&mut admin)
            .await;
    }
    admin.close().await.ok();
}

/// Creates a fresh database with the `tabula` schema migrated, and returns a pool on it.
pub(crate) async fn fresh_pool() -> PgPool {
    let pool = empty_pool().await;
    tabula_store_pg::migrate(&pool)
        .await
        .expect("migrate tabula schema");
    pool
}

/// Creates a fresh database with nothing in it, and returns a pool on it.
pub(crate) async fn empty_pool() -> PgPool {
    let shared = shared().await;
    let name = format!("{DB_PREFIX}{}_{}", unix_secs(), Uuid::new_v4().simple());
    let mut admin = PgConnection::connect(&format!("{}/postgres", shared.base_url))
        .await
        .expect("connect admin");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
        .execute(&mut admin)
        .await
        .expect("create database");
    admin.close().await.ok();
    PgPoolOptions::new()
        .max_connections(16)
        .connect(&format!("{}/{name}", shared.base_url))
        .await
        .expect("connect test database")
}
