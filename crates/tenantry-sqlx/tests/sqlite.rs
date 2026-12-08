//! Database per tenant on SQLite: a file per tenant. Needs no server.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

mod common;

use std::path::{Path, PathBuf};
use std::sync::Arc;

use common::{Hotel, hotel};
use sqlx::migrate::Migrator;
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::sqlite::{Isolation, Provisioner, SqlxBootstrapper, TenantDb, TenantPools};
use tenantry_sqlx::{Error, MigrateFleet as _};

/// A fresh directory, removed when dropped.
struct Scratch(PathBuf);

impl Scratch {
    fn new() -> Self {
        let dir = std::env::temp_dir().join(format!("tenantry-{}", common::unique_prefix()));
        std::fs::create_dir_all(&dir).unwrap();
        Self(dir)
    }

    fn files(&self) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(&self.0)
            .unwrap()
            .map(|e| e.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn pools(dir: &Path) -> TenantPools {
    TenantPools::builder()
        .directory(dir)
        .database_prefix("t_")
        .global_max_connections(4)
        .per_tenant_max_connections(2)
        .build()
        .unwrap()
}

async fn migrator() -> Migrator {
    Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/migrations_sqlite"
    )))
    .await
    .unwrap()
}

async fn add_room(name: String) {
    let db = TenantDb::current().unwrap();
    let mut tx = db.begin().await.unwrap();
    sqlx::query("INSERT INTO rooms (name) VALUES (?)")
        .bind(name)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
}

async fn rooms() -> Vec<String> {
    let pool = TenantDb::current().unwrap().pool().await.unwrap();
    sqlx::query_scalar("SELECT name FROM rooms ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn tenants_get_their_own_file() {
    let scratch = Scratch::new();
    let pools = pools(&scratch.0);
    let migrator = migrator().await;
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools.clone()))
        .listener_with({
            let pools = pools.clone();
            move |events| Provisioner::new(pools, events).migrator(migrator)
        })
        .build();

    for id in ["alpha", "beta"] {
        tenancy.create(hotel(id)).await.unwrap();
        tenancy
            .run(hotel(id), add_room(format!("{id}-101")))
            .await
            .unwrap();
    }
    for id in ["alpha", "beta"] {
        assert_eq!(
            tenancy.run(hotel(id), rooms()).await.unwrap(),
            [format!("{id}-101")]
        );
    }
    assert!(TenantDb::current().is_err());
    let files = scratch.files();
    assert!(files.contains(&"t_alpha.sqlite".to_owned()), "{files:?}");
    assert!(files.contains(&"t_beta.sqlite".to_owned()), "{files:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_file_is_not_created_on_connect() {
    let scratch = Scratch::new();
    let pools = pools(&scratch.0);
    assert!(pools.lease(&hotel("ghost")).await.is_err());
    assert!(scratch.files().is_empty(), "{:?}", scratch.files());
}

#[tokio::test(flavor = "multi_thread")]
async fn create_drop_and_concurrent_creates() {
    let scratch = Scratch::new();
    let pools = pools(&scratch.0);

    // Of several concurrent creates, exactly one wins.
    let attempts = (0..8).map(|_| {
        let pools = pools.clone();
        tokio::spawn(async move { pools.create_database(&hotel("race")).await })
    });
    let mut created = 0;
    for attempt in attempts {
        match attempt.await.unwrap() {
            Ok(_) => created += 1,
            Err(Error::AlreadyExists(_)) => {}
            Err(other) => panic!("{other}"),
        }
    }
    assert_eq!(created, 1);

    // Use it, so the WAL files exist, then drop: every file goes.
    let lease = pools.lease(&hotel("race")).await.unwrap();
    sqlx::query("CREATE TABLE t (x INTEGER)")
        .execute(lease.pool())
        .await
        .unwrap();
    drop(lease);
    pools.drop_database(&hotel("race")).await.unwrap();
    assert!(scratch.files().is_empty(), "{:?}", scratch.files());
    assert!(pools.lease(&hotel("race")).await.is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn the_budget_evicts_idle_pools() {
    let scratch = Scratch::new();
    let pools = pools(&scratch.0);
    for i in 0..5 {
        pools
            .create_database(&hotel(&format!("b{i}")))
            .await
            .unwrap();
    }
    // A budget of 4 with 2 per tenant: at most two pools open; a third evicts the least recent.
    for round in 0..3 {
        for i in 0..5 {
            let lease = pools.lease(&hotel(&format!("b{i}"))).await.unwrap();
            let n: i64 = sqlx::query_scalar("SELECT 1")
                .fetch_one(lease.pool())
                .await
                .unwrap();
            assert_eq!(n, 1, "round {round}");
        }
    }
    let stats = pools.stats();
    assert!(stats.live_pools <= 2, "{stats:?}");
    assert!(stats.evictions > 0, "{stats:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn fleet_migrations() {
    let scratch = Scratch::new();
    let pools = pools(&scratch.0);
    let tenants: Vec<Hotel> = (0..4).map(|i| hotel(&format!("f{i}"))).collect();
    for tenant in &tenants {
        pools.create_database(tenant).await.unwrap();
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants(tenants)).build();
    let migrator = Arc::new(migrator().await);
    let report = tenancy
        .for_each_tenant()
        .concurrency(2)
        .migrate(Isolation::from(pools.clone()), Arc::clone(&migrator))
        .await
        .unwrap();
    assert!(report.is_success());
    assert!(report.succeeded().all(|(_, v)| v == &[1, 2]));

    // Running again applies nothing.
    let again = pools.migrate(&hotel("f0"), &migrator).await.unwrap();
    assert!(again.is_empty());
}

#[tokio::test]
async fn verify_needs_a_server() {
    let scratch = Scratch::new();
    assert!(matches!(
        pools(&scratch.0).verify(1).await,
        Err(Error::Unsupported(_))
    ));
}

#[test]
fn a_directory_is_required() {
    assert!(matches!(
        TenantPools::builder().build(),
        Err(Error::Config(_))
    ));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cancelled_drop_does_not_lock_the_tenant_out() {
    let scratch = Scratch::new();
    let pools = pools(&scratch.0);
    pools.create_database(&hotel("kept")).await.unwrap();
    let lease = pools.lease(&hotel("kept")).await.unwrap();

    // The drop waits for the lease; its caller gives up first.
    let cancelled = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        pools.drop_database(&hotel("kept")),
    )
    .await;
    assert!(cancelled.is_err());
    drop(lease);

    // The database was not dropped, and the tenant is served again.
    let lease = pools.lease(&hotel("kept")).await.unwrap();
    let n: i64 = sqlx::query_scalar("SELECT 1")
        .fetch_one(lease.pool())
        .await
        .unwrap();
    assert_eq!(n, 1);
}
