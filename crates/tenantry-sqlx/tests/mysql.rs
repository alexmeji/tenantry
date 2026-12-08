//! Database per tenant and schema per tenant against MySQL.
//!
//! Needs `TENANTRY_TEST_MYSQL_URL` (a root URL, see `docker-compose.yml`). Without it the tests are
//! skipped, unless `TENANTRY_REQUIRE_DB=1`.

#![cfg(feature = "mysql")]
#![allow(clippy::unwrap_used)]

mod common;

use std::path::Path;
use std::sync::Arc;

use common::{Hotel, hotel};
use sqlx::migrate::Migrator;
use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlPoolOptions};
use sqlx::{AssertSqlSafe, MySql};
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::mysql::{
    Isolation, Provisioner, SchemaPerTenant, SqlxBootstrapper, TenantDb, TenantPools,
};
use tenantry_sqlx::{Error, MigrateFleet as _};

fn options() -> Option<MySqlConnectOptions> {
    if let Ok(url) = std::env::var("TENANTRY_TEST_MYSQL_URL") {
        return Some(url.parse().unwrap());
    }
    assert!(
        std::env::var_os("TENANTRY_REQUIRE_DB").is_none(),
        "TENANTRY_REQUIRE_DB is set but TENANTRY_TEST_MYSQL_URL is not"
    );
    eprintln!("skipping: TENANTRY_TEST_MYSQL_URL is not set");
    None
}

async fn admin(options: &MySqlConnectOptions) -> MySqlPool {
    MySqlPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap()
}

async fn migrator() -> Migrator {
    Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/migrations_mysql"
    )))
    .await
    .unwrap()
}

/// Drops every database whose name starts with `prefix`.
async fn drop_databases(admin: &MySqlPool, prefix: &str) {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(schema_name AS CHAR) FROM information_schema.schemata WHERE schema_name LIKE CONCAT(?, '%')",
    )
    .bind(prefix)
    .fetch_all(admin)
    .await
    .unwrap();
    for name in names {
        sqlx::raw_sql(AssertSqlSafe(format!("DROP DATABASE `{name}`")))
            .execute(admin)
            .await
            .unwrap();
    }
}

async fn databases(admin: &MySqlPool, prefix: &str) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT CAST(schema_name AS CHAR) FROM information_schema.schemata \
         WHERE schema_name LIKE CONCAT(?, '%') ORDER BY 1",
    )
    .bind(prefix)
    .fetch_all(admin)
    .await
    .unwrap()
}

async fn add_room(name: &str) {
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
    // Through the bare pool, as an ORM would use it.
    let pool = TenantDb::current().unwrap().pool().await.unwrap();
    sqlx::query_scalar("SELECT name FROM rooms ORDER BY id")
        .fetch_all(&pool)
        .await
        .unwrap()
}

/// Creates two tenants through the provisioner, writes as each, and checks each sees only its own.
async fn two_tenants_stay_apart(isolation: Isolation) {
    let migrator = migrator().await;
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .listener_with(move |events| Provisioner::new(isolation, events).migrator(migrator))
        .build();
    for id in ["alpha", "beta"] {
        tenancy.create(hotel(id)).await.unwrap();
        tenancy
            .run(hotel(id), add_room(&format!("{id}-101")))
            .await
            .unwrap();
    }
    for id in ["alpha", "beta"] {
        let seen = tenancy.run(hotel(id), rooms()).await.unwrap();
        assert_eq!(seen, [format!("{id}-101")]);
    }
    // Outside a tenant there is no database.
    assert!(TenantDb::current().is_err());
}

#[tokio::test(flavor = "multi_thread")]
async fn database_per_tenant() {
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let prefix = common::unique_prefix();
    let pools = TenantPools::builder()
        .admin_options(options)
        .database_prefix(&prefix)
        .per_tenant_max_connections(2)
        .build()
        .unwrap();

    two_tenants_stay_apart(pools.clone().into()).await;
    assert_eq!(
        databases(&admin, &prefix).await,
        [format!("{prefix}alpha"), format!("{prefix}beta")]
    );

    // Creating twice fails; dropping drains the pool first.
    assert!(matches!(
        pools.create_database(&hotel("alpha")).await,
        Err(Error::AlreadyExists(_))
    ));
    pools.drop_database(&hotel("alpha")).await.unwrap();
    assert_eq!(databases(&admin, &prefix).await, [format!("{prefix}beta")]);

    let report = pools.verify(1).await.unwrap();
    assert!(report.server_max_connections >= report.required);

    drop(pools);
    drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_database_is_not_created_on_connect() {
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let prefix = common::unique_prefix();
    let pools = TenantPools::builder()
        .admin_options(options)
        .database_prefix(&prefix)
        .build()
        .unwrap();
    // Never provisioned: the lease must fail, not land somewhere else.
    assert!(pools.lease(&hotel("ghost")).await.is_err());
    assert!(databases(&admin, &prefix).await.is_empty());
}

/// Every test that builds a `SchemaPerTenant` holds this MySQL named lock while building, so the
/// test that puts a table in `tenantry_no_tenant` can't make another test's build fail.
async fn locked<T>(admin: &MySqlPool, f: impl Future<Output = T>) -> T {
    let mut conn = admin.acquire().await.unwrap();
    let _: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK('tenantry_no_tenant_test', 60)")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let out = f.await;
    let _: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK('tenantry_no_tenant_test')")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    out
}

async fn schema_setup(prefix: &str) -> Option<(MySqlPool, SchemaPerTenant)> {
    let options = options()?;
    let admin = admin(&options).await;
    let schemas = locked(&admin, async {
        SchemaPerTenant::builder(options)
            .schema_prefix(prefix)
            .max_connections(2)
            .build()
            .await
            .unwrap()
    })
    .await;
    Some((admin, schemas))
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_per_tenant() {
    let prefix = common::unique_prefix();
    let Some((admin, schemas)) = schema_setup(&prefix).await else {
        return;
    };

    two_tenants_stay_apart(schemas.clone().into()).await;

    // The bare pool outside a tenant scope sits on the empty database: unqualified names fail.
    let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(schemas.pool())
        .await
        .unwrap();
    assert_eq!(database.as_deref(), Some("tenantry_no_tenant"));
    assert!(
        sqlx::query("SELECT * FROM rooms")
            .fetch_all(schemas.pool())
            .await
            .is_err()
    );

    schemas.pool().close().await;
    drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn the_bare_pool_follows_the_tenant_scope() {
    let prefix = common::unique_prefix();
    let Some((admin, schemas)) = schema_setup(&prefix).await else {
        return;
    };
    let isolation = Isolation::from(schemas.clone());
    let ids: Vec<String> = (0..6).map(|i| format!("s{i}")).collect();
    let migrator = migrator().await;
    for id in &ids {
        isolation.provision(&hotel(id)).await.unwrap();
        isolation.migrate(&hotel(id), &migrator).await.unwrap();
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO `{prefix}{id}`.rooms (name) VALUES (?)"
        )))
        .bind(id)
        .execute(&admin)
        .await
        .unwrap();
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants(ids.iter().map(|i| hotel(i))))
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .build();

    // Many interleaved tasks on a two-connection pool: each must always be on its own database.
    let mut tasks = Vec::new();
    for round in 0..16 {
        for id in &ids {
            let (tenancy, id) = (tenancy.clone(), id.clone());
            let expected = format!("{prefix}{id}");
            tasks.push(tokio::spawn(async move {
                tenancy
                    .run(hotel(&id), async move {
                        let pool = TenantDb::current().unwrap().pool().await.unwrap();
                        if round % 2 == 0 {
                            tokio::task::yield_now().await;
                        }
                        let on: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
                            .fetch_one(&pool)
                            .await
                            .unwrap();
                        assert_eq!(on.as_deref(), Some(expected.as_str()));
                        // A cached prepared statement must not keep reading the tenant it was
                        // prepared for: each tenant's table has exactly its own row.
                        let names: Vec<String> = sqlx::query_scalar("SELECT name FROM rooms")
                            .fetch_all(&pool)
                            .await
                            .unwrap();
                        assert_eq!(names, [id.as_str()]);
                    })
                    .await
                    .unwrap();
            }));
        }
    }
    for task in tasks {
        task.await.unwrap();
    }
    // A task without a tenant never inherits one.
    let on: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
        .fetch_one(schemas.pool())
        .await
        .unwrap();
    assert_eq!(on.as_deref(), Some("tenantry_no_tenant"));

    drop(tenancy);
    schemas.pool().close().await;
    drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn tables_in_the_no_tenant_database_are_refused() {
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let result = locked(&admin, async {
        sqlx::raw_sql(
            "CREATE DATABASE IF NOT EXISTS tenantry_no_tenant; \
             CREATE TABLE tenantry_no_tenant.oops (id int)",
        )
        .execute(&admin)
        .await
        .unwrap();
        let result = SchemaPerTenant::builder(options).build().await;
        sqlx::raw_sql("DROP TABLE tenantry_no_tenant.oops")
            .execute(&admin)
            .await
            .unwrap();
        result
    })
    .await;
    assert!(matches!(result, Err(Error::Config(_))), "{result:?}");
}

#[tokio::test(flavor = "multi_thread")]
async fn fleet_migrations_and_concurrent_replicas() {
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let prefix = common::unique_prefix();
    let build = || {
        TenantPools::builder()
            .admin_options(options.clone())
            .database_prefix(&prefix)
            .global_max_connections(4)
            .per_tenant_max_connections(2)
            .build()
            .unwrap()
    };
    let pools = build();
    let tenants: Vec<Hotel> = (0..5).map(|i| hotel(&format!("f{i}"))).collect();
    for tenant in &tenants {
        pools.create_database(tenant).await.unwrap();
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants(tenants.clone())).build();
    let migrator = Arc::new(migrator().await);
    let report = tenancy
        .for_each_tenant()
        .concurrency(4)
        .migrate(Isolation::from(pools.clone()), Arc::clone(&migrator))
        .await
        .unwrap();
    assert!(
        report.is_success(),
        "{:?}",
        report.failed().collect::<Vec<_>>()
    );
    assert!(report.succeeded().all(|(_, v)| v == &[1, 2]));

    // Two "replicas" migrating a fresh tenant at once: MySQL's GET_LOCK serializes them.
    let fresh = hotel("fresh");
    pools.create_database(&fresh).await.unwrap();
    let other = build();
    let (a, b) = tokio::join!(
        pools.migrate(&fresh, &migrator),
        other.migrate(&fresh, &migrator)
    );
    a.unwrap();
    b.unwrap();
    let applied: Vec<i64> = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT version FROM `{prefix}fresh`._sqlx_migrations ORDER BY version"
    )))
    .fetch_all(&admin)
    .await
    .unwrap();
    assert_eq!(applied, [1, 2]);

    drop((tenancy, pools, other));
    drop_databases(&admin, &prefix).await;
}

#[test]
fn row_level_is_postgres_only() {
    // There is no `tenantry_sqlx::mysql::RowLevel`, and the generic one has no MySQL builder.
    // This test documents that at the type level: it only has to compile.
    fn _isolation_kinds(i: &Isolation) -> &'static str {
        i.name()
    }
    let _: Option<tenantry_sqlx::generic::RowLevel<MySql>> = None;
}

#[test]
fn the_builder_does_not_print_credentials() {
    let builder = TenantPools::builder().admin_url("mysql://root:SuperSecretMy@db.internal/mysql");
    let printed = format!("{builder:?}");
    assert!(!printed.contains("SuperSecretMy"), "{printed}");
}

#[tokio::test(flavor = "multi_thread")]
async fn an_abandoned_transaction_is_rolled_back_not_handed_on() {
    let prefix = common::unique_prefix();
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let schemas = locked(&admin, async {
        SchemaPerTenant::builder(options)
            .schema_prefix(&prefix)
            .max_connections(1)
            .build()
            .await
            .unwrap()
    })
    .await;
    let isolation = Isolation::from(schemas.clone());
    let migrator = migrator().await;
    for id in ["alpha", "beta"] {
        isolation.provision(&hotel(id)).await.unwrap();
        isolation.migrate(&hotel(id), &migrator).await.unwrap();
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants([hotel("alpha"), hotel("beta")]))
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .build();

    tenancy
        .run(hotel("alpha"), async {
            let db = TenantDb::current().unwrap();
            let mut conn = db.acquire().await.unwrap();
            // A transaction sqlx doesn't track, abandoned before commit.
            sqlx::raw_sql("BEGIN; INSERT INTO rooms (name) VALUES ('uncommitted')")
                .execute(&mut *conn)
                .await
                .unwrap();
        })
        .await
        .unwrap();
    // The next tenant's COMMIT must not commit it.
    tenancy
        .run(hotel("beta"), async {
            let db = TenantDb::current().unwrap();
            let mut conn = db.acquire().await.unwrap();
            sqlx::raw_sql("COMMIT").execute(&mut *conn).await.unwrap();
        })
        .await
        .unwrap();
    assert!(
        tenancy
            .run(hotel("alpha"), rooms())
            .await
            .unwrap()
            .is_empty()
    );

    drop(tenancy);
    schemas.pool().close().await;
    drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_tenant_without_a_database_does_not_stall_the_others() {
    let prefix = common::unique_prefix();
    let Some((admin, schemas)) = schema_setup(&prefix).await else {
        return;
    };
    let isolation = Isolation::from(schemas.clone());
    let migrator = migrator().await;
    isolation.provision(&hotel("real")).await.unwrap();
    isolation.migrate(&hotel("real"), &migrator).await.unwrap();
    // `ghost` is a known tenant whose database was never created.
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants([hotel("real"), hotel("ghost")]))
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .build();

    let started = std::time::Instant::now();
    let ghosts: Vec<_> = (0..2)
        .map(|_| {
            let tenancy = tenancy.clone();
            tokio::spawn(async move {
                tenancy
                    .run(hotel("ghost"), async {
                        let pool = TenantDb::current().unwrap().pool().await.unwrap();
                        sqlx::query("SELECT name FROM rooms").fetch_all(&pool).await
                    })
                    .await
                    .unwrap()
            })
        })
        .collect();
    let real = tenancy.run(hotel("real"), rooms()).await.unwrap();
    assert!(real.is_empty());
    for ghost in ghosts {
        // Fails closed: the ghost's connection sits on the empty database.
        assert!(ghost.await.unwrap().is_err());
    }
    // Well under the 5s acquire timeout the pool would otherwise burn.
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "{:?}",
        started.elapsed()
    );

    drop(tenancy);
    schemas.pool().close().await;
    drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn user_variables_do_not_reach_the_next_tenant() {
    let prefix = common::unique_prefix();
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let schemas = locked(&admin, async {
        SchemaPerTenant::builder(options)
            .schema_prefix(&prefix)
            .max_connections(1)
            .build()
            .await
            .unwrap()
    })
    .await;
    let isolation = Isolation::from(schemas.clone());
    for id in ["alpha", "beta"] {
        isolation.provision(&hotel(id)).await.unwrap();
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants([hotel("alpha"), hotel("beta")]))
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .build();

    tenancy
        .run(hotel("alpha"), async {
            let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
            sqlx::raw_sql("SET @api_key = 'secret-of-alpha'")
                .execute(&mut *conn)
                .await
                .unwrap();
        })
        .await
        .unwrap();
    // One connection in the pool: beta gets the same one, or a new one if it was closed.
    let seen: Option<String> = tenancy
        .run(hotel("beta"), async {
            let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
            sqlx::query_scalar("SELECT @api_key")
                .fetch_one(&mut *conn)
                .await
                .unwrap()
        })
        .await
        .unwrap();
    assert_eq!(seen, None, "beta read a variable alpha set");

    drop(tenancy);
    schemas.pool().close().await;
    drop_databases(&admin, &prefix).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_user_that_cannot_check_variables_is_refused_with_advice() {
    let prefix = common::unique_prefix();
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let user = format!("{prefix}app");
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE USER '{user}'@'%' IDENTIFIED BY 'app'; GRANT ALL ON *.* TO '{user}'@'%'; \
         REVOKE SELECT ON *.* FROM '{user}'@'%'; GRANT SELECT ON `{prefix}%`.* TO '{user}'@'%'; \
         GRANT SELECT ON information_schema.* TO '{user}'@'%';"
    )))
    .execute(&admin)
    .await
    .ok();
    let app = options.clone().username(&user).password("app");
    let refused = locked(
        &admin,
        SchemaPerTenant::builder(app.clone())
            .schema_prefix(&prefix)
            .build(),
    )
    .await;
    match refused {
        Err(Error::Config(msg)) => assert!(msg.contains("allow_user_variables"), "{msg}"),
        other => panic!("expected a configuration error, got {other:?}"),
    }
    // Opting out builds.
    let schemas = locked(
        &admin,
        SchemaPerTenant::builder(app)
            .schema_prefix(&prefix)
            .allow_user_variables()
            .build(),
    )
    .await
    .unwrap();
    schemas.pool().close().await;

    sqlx::raw_sql(AssertSqlSafe(format!("DROP USER '{user}'@'%'")))
        .execute(&admin)
        .await
        .unwrap();
    drop_databases(&admin, &prefix).await;
}

store_domains!(tenantry_sqlx::MySqlTenantStore<Hotel>);

#[tokio::test(flavor = "multi_thread")]
async fn the_mysql_tenant_store() {
    use tenantry::TenantStore as _;
    use tenantry_sqlx::MySqlTenantStore;

    let prefix = common::unique_prefix();
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let database = format!("{prefix}store");
    sqlx::raw_sql(AssertSqlSafe(format!("CREATE DATABASE `{database}`")))
        .execute(&admin)
        .await
        .unwrap();
    let central = MySqlPoolOptions::new()
        .max_connections(4)
        .connect_with(options.database(&database))
        .await
        .unwrap();
    let store = MySqlTenantStore::<Hotel>::new(central.clone());
    store.setup().await.unwrap();
    store.setup().await.unwrap(); // idempotent
    let reusing = MySqlTenantStore::new(central.clone()).allow_id_reuse();
    common::exercise_store(&store, &reusing, &store).await;

    // A delete and an insert of the same id, racing: the insert never wins with a retired id.
    for round in 0..20 {
        let id = format!("r{round}");
        store.insert(&hotel(&id)).await.unwrap();
        let tenant_id: tenantry::TenantId = id.parse().unwrap();
        let deleter = store.clone();
        let delete = tokio::spawn(async move { deleter.delete(&tenant_id).await });
        let inserter = store.clone();
        let tenant = hotel(&id);
        let insert = tokio::spawn(async move { inserter.insert(&tenant).await });
        assert!(delete.await.unwrap().unwrap());
        assert!(
            insert.await.unwrap().is_err(),
            "round {round}: a retired id was reused"
        );
    }

    central.close().await;
    drop_databases(&admin, &prefix).await;
}
