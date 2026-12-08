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

fn tight_pools(dir: &Path) -> TenantPools {
    TenantPools::builder()
        .directory(dir)
        .database_prefix("t_")
        .global_max_connections(2)
        .per_tenant_max_connections(1)
        .acquire_timeout(std::time::Duration::from_millis(500))
        .build()
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn waiters_for_a_full_budget_all_give_up_within_the_timeout() {
    let scratch = Scratch::new();
    // One build at a time: waiters must not queue for it one timeout after another.
    let pools = TenantPools::builder()
        .directory(&scratch.0)
        .database_prefix("t_")
        .global_max_connections(2)
        .per_tenant_max_connections(1)
        .max_concurrent_pool_builds(1)
        .acquire_timeout(std::time::Duration::from_millis(500))
        .build()
        .unwrap();
    for i in 0..12 {
        pools
            .create_database(&hotel(&format!("w{i}")))
            .await
            .unwrap();
    }
    // Two leased (idle but pinned) pools fill the budget.
    let _held = (
        pools.lease(&hotel("w0")).await.unwrap(),
        pools.lease(&hotel("w1")).await.unwrap(),
    );
    let started = std::time::Instant::now();
    let waiters: Vec<_> = (2..12)
        .map(|i| {
            let pools = pools.clone();
            tokio::spawn(async move { pools.lease(&hotel(&format!("w{i}"))).await.map(drop) })
        })
        .collect();
    for waiter in waiters {
        assert!(matches!(waiter.await.unwrap(), Err(Error::Exhausted)));
    }
    // Each waiter gets one timeout in total, not one per step or per waiter ahead of it.
    assert!(
        started.elapsed() < std::time::Duration::from_millis(1200),
        "{:?}",
        started.elapsed()
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_released_lease_wakes_a_waiter_at_once() {
    let scratch = Scratch::new();
    let pools = TenantPools::builder()
        .directory(&scratch.0)
        .database_prefix("t_")
        .global_max_connections(1)
        .per_tenant_max_connections(1)
        .acquire_timeout(std::time::Duration::from_secs(5))
        .build()
        .unwrap();
    pools.create_database(&hotel("a")).await.unwrap();
    pools.create_database(&hotel("b")).await.unwrap();
    let held = pools.lease(&hotel("a")).await.unwrap();
    let waiter = {
        let pools = pools.clone();
        tokio::spawn(async move {
            let started = std::time::Instant::now();
            pools.lease(&hotel("b")).await.unwrap();
            started.elapsed()
        })
    };
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    drop(held);
    let waited = waiter.await.unwrap();
    assert!(
        waited < std::time::Duration::from_millis(1000),
        "{waited:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pool_kept_beyond_its_lease_does_not_hang_eviction() {
    let scratch = Scratch::new();
    let pools = tight_pools(&scratch.0);
    for id in ["kept", "x", "y"] {
        pools.create_database(&hotel(id)).await.unwrap();
    }
    // Misuse: a connection from a clone of the pool, held after the lease is gone.
    let lease = pools.lease(&hotel("kept")).await.unwrap();
    let escaped = lease.pool().clone();
    let held = escaped.acquire().await.unwrap();
    drop(lease);

    // Leasing two others has to evict `kept`. That must not wait for the held connection
    // forever: it fails within the timeout instead (the budget stays taken until the connection
    // really closes).
    let started = std::time::Instant::now();
    let x = pools.lease(&hotel("x")).await.unwrap();
    let y = tokio::time::timeout(std::time::Duration::from_secs(3), pools.lease(&hotel("y")))
        .await
        .expect("eviction hung on a connection held outside the lease");
    assert!(matches!(y, Err(Error::Exhausted)), "{y:?}");
    assert!(started.elapsed() < std::time::Duration::from_secs(2));

    // Once the connection goes back, its budget returns and `y` can be served.
    drop(held);
    drop(x);
    pools.lease(&hotel("y")).await.unwrap();
}

/// Runs both ways: as usual (SQLite with `ATTACH`), and built with
/// `LIBSQLITE3_FLAGS="-DSQLITE_MAX_ATTACHED=0"`.
#[tokio::test(flavor = "multi_thread")]
async fn attach_can_be_required_off() {
    let scratch = Scratch::new();
    let pools = TenantPools::builder()
        .directory(&scratch.0)
        .database_prefix("t_")
        .require_attach_disabled()
        .build()
        .unwrap();
    let isolation = Isolation::from(pools.clone());
    for id in ["alpha", "beta"] {
        isolation.provision(&hotel(id)).await.unwrap();
    }
    let alpha = isolation.tenant_db(&hotel("alpha")).unwrap();

    if tenantry_sqlx::sqlite::attach_is_disabled().await.unwrap() {
        // Alpha works, and can't open beta's file.
        let mut conn = alpha.acquire().await.unwrap();
        let beta_file = scratch.0.join("t_beta.sqlite");
        let attach = sqlx::query("ATTACH DATABASE ? AS beta")
            .bind(beta_file.to_string_lossy().into_owned())
            .execute(&mut *conn)
            .await;
        let err = attach.unwrap_err().to_string();
        assert!(err.contains("too many attached databases"), "{err}");
    } else {
        // No tenant pool opens, so the build can't ship without the flag.
        match alpha.acquire().await {
            Err(Error::Config(msg)) => assert!(msg.contains("SQLITE_MAX_ATTACHED=0"), "{msg}"),
            Err(other) => panic!("expected a configuration error, got {other}"),
            Ok(_) => panic!("expected a configuration error, got a connection"),
        }
    }
    drop((alpha, isolation, pools));
}

/// Three tenants with a request in flight each, and room for two pools.
async fn three_open_handles(pools: TenantPools) -> Vec<Result<(), Error>> {
    let isolation = Isolation::from(pools);
    let migrator = migrator().await;
    let mut handles = Vec::new();
    for id in ["alpha", "beta", "gamma"] {
        isolation.provision(&hotel(id)).await.unwrap();
        isolation.migrate(&hotel(id), &migrator).await.unwrap();
        handles.push(isolation.tenant_db(&hotel(id)).unwrap());
    }
    let mut results = Vec::new();
    // Each handle runs one query and stays alive, like a request that isn't finished yet.
    for db in &handles {
        let result = async {
            let mut conn = db.acquire().await?;
            sqlx::query("SELECT count(*) FROM rooms")
                .execute(&mut *conn)
                .await?;
            Ok(())
        }
        .await;
        results.push(result);
    }
    results
}

#[tokio::test(flavor = "multi_thread")]
async fn by_default_a_lease_lasts_as_long_as_the_handle() {
    let scratch = Scratch::new();
    let results = three_open_handles(tight_pools(&scratch.0)).await;
    assert!(results[0].is_ok() && results[1].is_ok());
    assert!(matches!(results[2], Err(Error::Exhausted)));
}

#[tokio::test(flavor = "multi_thread")]
async fn leasing_per_connection_serves_more_tenants_than_fit_at_once() {
    let scratch = Scratch::new();
    let pools = TenantPools::builder()
        .directory(&scratch.0)
        .database_prefix("t_")
        .global_max_connections(2)
        .per_tenant_max_connections(1)
        .acquire_timeout(std::time::Duration::from_millis(500))
        .lease_per_connection()
        .build()
        .unwrap();
    for result in three_open_handles(pools).await {
        result.unwrap();
    }
}

store_domains!(tenantry_sqlx::SqliteTenantStore<Hotel>);

#[tokio::test(flavor = "multi_thread")]
async fn the_sqlite_tenant_store() {
    use sqlx::sqlite::{SqliteConnectOptions, SqlitePoolOptions};
    use tenantry_sqlx::SqliteTenantStore;

    let scratch = Scratch::new();
    let central = SqlitePoolOptions::new()
        .max_connections(4)
        .connect_with(
            SqliteConnectOptions::new()
                .filename(scratch.0.join("central.sqlite"))
                .create_if_missing(true)
                // Without foreign keys, deleting a tenant must still remove its domains.
                .foreign_keys(false),
        )
        .await
        .unwrap();
    let store = SqliteTenantStore::<Hotel>::new(central.clone());
    store.setup().await.unwrap();
    store.setup().await.unwrap(); // idempotent
    let reusing = SqliteTenantStore::new(central.clone()).allow_id_reuse();
    common::exercise_store(&store, &reusing, &store).await;
    central.close().await;
}
