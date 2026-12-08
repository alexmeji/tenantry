//! Database-per-tenant: pools, budget, eviction, provisioning and migrations against PostgreSQL.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{Hotel, hotel};
use tenantry::{BoxError, InMemoryStore, Listener, Tenancy, TenancyEvent, TenantStore};
use tenantry_sqlx::{Error, Provisioner, SqlxBootstrapper, TenantDb, TenantPools};

fn pools(
    options: &sqlx::postgres::PgConnectOptions,
    prefix: &str,
) -> tenantry_sqlx::TenantPoolsBuilder {
    TenantPools::builder()
        .admin_options(options.clone())
        .database_prefix(prefix)
        .acquire_timeout(Duration::from_secs(3))
}

#[tokio::test(flavor = "multi_thread")]
async fn tenants_only_see_their_own_database() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    let pools = pools(&options, &prefix).build().unwrap();
    let migrator = common::migrator().await;

    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools.clone()))
        .build();

    for id in ["alpha", "beta"] {
        let tenant = hotel(id);
        pools.create_database(&tenant).await.unwrap();
        assert_eq!(pools.migrate(&tenant, &migrator).await.unwrap(), vec![1, 2]);
        // Up to date: a second run applies nothing.
        assert!(pools.migrate(&tenant, &migrator).await.unwrap().is_empty());

        tenancy
            .run(tenant, async move {
                let db = TenantDb::current().unwrap();
                let mut conn = db.acquire().await.unwrap();
                sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
                    .bind(format!("{id}-101"))
                    .execute(&mut *conn)
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
    }

    for id in ["alpha", "beta"] {
        let (database, rooms) = tenancy
            .run(hotel(id), async {
                let db = TenantDb::current().unwrap();
                let mut conn = db.acquire().await.unwrap();
                let database: String = sqlx::query_scalar("SELECT current_database()")
                    .fetch_one(&mut *conn)
                    .await
                    .unwrap();
                let rooms: Vec<String> = sqlx::query_scalar("SELECT name FROM rooms")
                    .fetch_all(&mut *conn)
                    .await
                    .unwrap();
                (database, rooms)
            })
            .await
            .unwrap();
        assert_eq!(database, format!("{prefix}{id}"));
        assert_eq!(rooms, vec![format!("{id}-101")]);
    }

    drop(tenancy);
    drop(pools);
    common::drop_databases(&admin, &prefix).await;
}

#[tokio::test]
async fn tenant_db_fails_closed_outside_a_tenant() {
    let err = TenantDb::current().unwrap_err();
    assert!(
        matches!(err, Error::Tenancy(tenantry::TenancyError::NoTenant)),
        "{err:?}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn budget_is_never_exceeded_and_idle_pools_are_evicted() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    // Room for two pools of two connections.
    let pools = pools(&options, &prefix)
        .global_max_connections(4)
        .per_tenant_max_connections(2)
        .build()
        .unwrap();

    let tenants: Vec<Hotel> = (0..6).map(|i| hotel(&format!("h{i}"))).collect();
    for tenant in &tenants {
        pools.create_database(tenant).await.unwrap();
    }

    for tenant in &tenants {
        let lease = pools.lease(tenant).await.unwrap();
        // Use both connections of the pool at once.
        let (mut a, mut b) = (
            lease.acquire().await.unwrap(),
            lease.acquire().await.unwrap(),
        );
        sqlx::query("SELECT 1").execute(&mut *a).await.unwrap();
        sqlx::query("SELECT 1").execute(&mut *b).await.unwrap();

        let stats = pools.stats();
        assert!(stats.reserved <= 4, "{stats:?}");
        assert!(stats.live_pools <= 2, "{stats:?}");
        assert!(common::open_connections(&admin, &prefix).await <= 4);
    }

    let stats = pools.stats();
    assert_eq!(stats.pool_builds, 6);
    assert_eq!(stats.evictions, 4);

    drop(pools);
    common::drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_full_budget_of_busy_pools_gives_back_pressure() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    let pools = pools(&options, &prefix)
        .global_max_connections(2)
        .per_tenant_max_connections(2)
        .acquire_timeout(Duration::from_millis(300))
        .build()
        .unwrap();
    let (a, b) = (hotel("busy"), hotel("waiting"));
    pools.create_database(&a).await.unwrap();
    pools.create_database(&b).await.unwrap();

    let held = pools.lease(&a).await.unwrap();
    // `a` is in use, so it can't be evicted, and there's no budget for `b`.
    assert!(matches!(pools.lease(&b).await, Err(Error::Exhausted)));

    // Once `a` is released, `b` gets its budget by evicting it.
    drop(held);
    pools.lease(&b).await.unwrap();
    assert_eq!(pools.stats().evictions, 1);

    drop(pools);
    common::drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn concurrent_first_requests_build_one_pool() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    let pools = pools(&options, &prefix).build().unwrap();
    let tenant = hotel("popular");
    pools.create_database(&tenant).await.unwrap();

    let tasks: Vec<_> = (0..32)
        .map(|_| {
            let (pools, tenant) = (pools.clone(), tenant.clone());
            tokio::spawn(async move {
                let lease = pools.lease(&tenant).await.unwrap();
                sqlx::query("SELECT 1").execute(lease.pool()).await.unwrap();
            })
        })
        .collect();
    for task in tasks {
        task.await.unwrap();
    }
    assert_eq!(pools.stats().pool_builds, 1);

    drop(pools);
    common::drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn dropping_a_database_waits_for_its_users() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    let pools = pools(&options, &prefix)
        .drain_timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    let tenant = hotel("leaving");
    let database = pools.create_database(&tenant).await.unwrap();

    let lease = pools.lease(&tenant).await.unwrap();
    assert!(matches!(
        pools.drop_database(&tenant).await,
        Err(Error::Busy)
    ));
    assert!(common::database_exists(&admin, &database).await);

    drop(lease);
    pools.drop_database(&tenant).await.unwrap();
    assert!(!common::database_exists(&admin, &database).await);
}

#[tokio::test(flavor = "multi_thread")]
async fn verify_checks_the_budget_against_the_server() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let pools = pools(&options, &common::unique_prefix())
        .global_max_connections(50)
        .build()
        .unwrap();
    let report = pools.verify(1).await.unwrap();
    assert_eq!(report.required, 52);
    assert!(matches!(
        pools.verify(1000).await,
        Err(Error::BudgetTooLarge { .. })
    ));
}

/// Records the names of the events it sees.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<String>>>);

impl Listener for Seen {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        let entry = match event {
            TenancyEvent::Migrated { versions, .. } => format!("migrated {versions:?}"),
            other => other.name().to_owned(),
        };
        self.0.lock().unwrap().push(entry);
        Ok(())
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn creating_a_tenant_provisions_and_migrates_it() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    let pools = pools(&options, &prefix).build().unwrap();
    let migrator = common::migrator().await;
    let seen = Seen::default();

    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools.clone()))
        .listener(seen.clone())
        .listener_with({
            let pools = pools.clone();
            move |events| {
                Provisioner::new(pools, events)
                    .migrator(migrator)
                    .deprovision_on_delete()
            }
        })
        .build();

    tenancy.create(hotel("fresh")).await.unwrap();
    assert!(common::database_exists(&admin, &format!("{prefix}fresh")).await);
    // Listeners run in registration order: `seen` sees `created` before the provisioner reacts
    // to it and dispatches its own events.
    assert_eq!(
        *seen.0.lock().unwrap(),
        ["creating", "created", "database_created", "migrated [1, 2]"]
    );

    // Usable right away.
    tenancy
        .run(hotel("fresh"), async {
            let db = TenantDb::current().unwrap();
            let mut conn = db.acquire().await.unwrap();
            sqlx::query("INSERT INTO rooms (name, floor) VALUES ('1', 2)")
                .execute(&mut *conn)
                .await
                .unwrap();
        })
        .await
        .unwrap();

    // Deleting drops the database (once the pool is drained).
    tenancy.delete(&"fresh".parse().unwrap()).await.unwrap();
    assert!(!common::database_exists(&admin, &format!("{prefix}fresh")).await);

    drop(tenancy);
    common::drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_migration_leaves_no_half_created_tenant() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    let pools = pools(&options, &prefix).build().unwrap();
    let migrator = common::broken_migrator().await;

    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .listener_with({
            let pools = pools.clone();
            move |events| Provisioner::new(pools, events).migrator(migrator)
        })
        .build();

    assert!(tenancy.create(hotel("doomed")).await.is_err());
    assert!(
        tenancy
            .store()
            .find(&"doomed".parse().unwrap())
            .await
            .unwrap()
            .is_none()
    );
    assert!(!common::database_exists(&admin, &format!("{prefix}doomed")).await);

    drop(tenancy);
    common::drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_the_fleet_stays_within_the_budget() {
    use tenantry_sqlx::MigrateFleet as _;

    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    // Room for two pools at a time, while the fleet run asks for four tenants at once.
    let pools = pools(&options, &prefix)
        .global_max_connections(4)
        .per_tenant_max_connections(2)
        .build()
        .unwrap();
    let ids: Vec<String> = (0..6).map(|i| format!("f{i}")).collect();
    let tenants: Vec<Hotel> = ids.iter().map(|i| hotel(i)).collect();
    for tenant in &tenants {
        pools.create_database(tenant).await.unwrap();
    }
    // One tenant whose database was never created.
    let store = InMemoryStore::with_tenants(tenants.into_iter().chain([hotel("nodb")]));
    let seen = Seen::default();
    let tenancy = Tenancy::builder(store).listener(seen.clone()).build();

    let migrator = Arc::new(common::migrator().await);
    let report = tenancy
        .for_each_tenant()
        .concurrency(4)
        .continue_on_error()
        .migrate(pools.clone(), Arc::clone(&migrator))
        .await
        .unwrap();
    assert_eq!(report.succeeded().count(), 6);
    assert!(report.succeeded().all(|(_, versions)| versions == &[1, 2]));
    let failed: Vec<&str> = report.failed().map(|(id, _)| id.as_str()).collect();
    assert_eq!(failed, ["nodb"]);
    assert_eq!(
        seen.0
            .lock()
            .unwrap()
            .iter()
            .filter(|e| e.starts_with("migrated"))
            .count(),
        6
    );
    assert!(pools.stats().reserved <= 4);
    assert!(pools.stats().evictions >= 4);

    // Up to date: nothing applied the second time.
    let report = tenancy
        .for_each_tenant()
        .only(ids.iter().map(|i| i.parse().unwrap()))
        .migrate(pools.clone(), migrator)
        .await
        .unwrap();
    assert!(report.is_success());
    assert!(report.succeeded().all(|(_, versions)| versions.is_empty()));

    drop(tenancy);
    drop(pools);
    common::drop_databases(&admin, &prefix).await;
}

/// Two processes migrating the same tenant at once: sqlx's advisory lock serializes them, so both
/// succeed and each migration is applied exactly once.
#[tokio::test(flavor = "multi_thread")]
async fn concurrent_migrations_of_one_tenant_do_not_collide() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let prefix = common::unique_prefix();
    let admin = common::admin_pool(&options).await;
    // Two independent `TenantPools`, like two replicas.
    let (a, b) = (
        pools(&options, &prefix).build().unwrap(),
        pools(&options, &prefix).build().unwrap(),
    );
    let tenant = hotel("shared");
    let database = a.create_database(&tenant).await.unwrap();
    let migrator = common::migrator().await;

    let (ra, rb) = tokio::join!(a.migrate(&tenant, &migrator), b.migrate(&tenant, &migrator));
    ra.unwrap();
    rb.unwrap();

    let db = common::admin_pool(&options.clone().database(&database)).await;
    let applied: Vec<i64> =
        sqlx::query_scalar("SELECT version FROM _sqlx_migrations ORDER BY version")
            .fetch_all(&db)
            .await
            .unwrap();
    assert_eq!(applied, [1, 2]);
    db.close().await;

    drop((a, b));
    common::drop_databases(&admin, &prefix).await;
}

#[test]
fn the_builder_does_not_print_credentials() {
    let builder = TenantPools::builder()
        .admin_url("postgres://admin:SuperSecretPg@db.internal/postgres")
        .tenant_options(
            "postgres://app:AnotherSecret@db.internal/x"
                .parse()
                .unwrap(),
        );
    let printed = format!("{builder:?}");
    assert!(!printed.contains("SuperSecretPg"), "{printed}");
    assert!(!printed.contains("AnotherSecret"), "{printed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn waiters_on_an_unreachable_server_fail_together() {
    // Nothing listens on port 1: every connection attempt is refused, and sqlx retries until the
    // acquire timeout.
    let pools = TenantPools::builder()
        .admin_url("postgres://user:pass@127.0.0.1:1/postgres")
        .acquire_timeout(std::time::Duration::from_millis(500))
        .build()
        .unwrap();
    let started = std::time::Instant::now();
    let waiters: Vec<_> = (0..5)
        .map(|_| {
            let pools = pools.clone();
            tokio::spawn(async move { pools.lease(&common::hotel("down")).await.map(drop) })
        })
        .collect();
    for waiter in waiters {
        assert!(waiter.await.unwrap().is_err());
    }
    // Not one timeout per waiter in turn.
    assert!(
        started.elapsed() < std::time::Duration::from_millis(1500),
        "{:?}",
        started.elapsed()
    );
}
