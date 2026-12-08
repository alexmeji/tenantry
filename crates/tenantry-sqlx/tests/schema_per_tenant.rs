//! Schema-per-tenant against PostgreSQL.

#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel};
use sqlx::Connection as _;
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::DatabaseLocation;
use tenantry_sqlx::{Error, Isolation, Provisioner, SchemaPerTenant, SqlxBootstrapper, TenantDb};

/// A tenant whose schema has an explicit name.
#[derive(Clone)]
struct Named(Hotel, String);

impl tenantry::Tenant for Named {
    fn id(&self) -> &tenantry::TenantId {
        &self.0.id
    }
}

impl tenantry_sqlx::TenantWithDatabase for Named {
    fn database(&self) -> DatabaseLocation {
        DatabaseLocation::Named(self.1.clone())
    }
}

fn hotel_named(name: &str) -> Named {
    Named(hotel("legacy"), name.to_owned())
}

async fn setup() -> Option<(sqlx::PgPool, String, SchemaPerTenant)> {
    let options = common::admin_options()?;
    let admin = common::admin_pool(&options).await;
    let database = format!("{}schemas", common::unique_prefix());
    let options = common::scratch_database(&admin, &options, &database).await;
    let schemas = SchemaPerTenant::builder(options)
        .schema_prefix("tenant_")
        .max_connections(2)
        .build()
        .await
        .unwrap();
    Some((admin, database, schemas))
}

#[tokio::test(flavor = "multi_thread")]
async fn tenants_only_see_their_own_schema() {
    let Some((admin, database, schemas)) = setup().await else {
        return;
    };
    let migrator = common::migrator().await;

    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(schemas.clone()))
        .listener_with({
            let schemas = schemas.clone();
            move |events| Provisioner::new(schemas, events).migrator(migrator)
        })
        .build();

    for id in ["alpha", "beta"] {
        tenancy.create(hotel(id)).await.unwrap();
        tenancy
            .run(hotel(id), async move {
                let db = TenantDb::current().unwrap();
                let mut tx = db.begin().await.unwrap();
                sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
                    .bind(format!("{id}-101"))
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            })
            .await
            .unwrap();
    }

    for id in ["alpha", "beta"] {
        let rooms: Vec<String> = tenancy
            .run(hotel(id), async {
                let db = TenantDb::current().unwrap();
                let mut conn = db.acquire().await.unwrap();
                sqlx::query_scalar("SELECT name FROM rooms")
                    .fetch_all(&mut *conn)
                    .await
                    .unwrap()
            })
            .await
            .unwrap();
        assert_eq!(rooms, vec![format!("{id}-101")]);
    }

    // The bare pool has no tenant schema: unqualified names don't resolve, even on a connection
    // a tenant just returned (2 connections, so they have all been used by now).
    for _ in 0..4 {
        let err = sqlx::query("SELECT * FROM rooms")
            .execute(schemas.pool())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("does not exist"), "{err}");
    }

    drop(tenancy);
    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_an_unprovisioned_schema_fails() {
    let Some((admin, database, schemas)) = setup().await else {
        return;
    };
    let isolation = Isolation::from(schemas.clone());
    let err = isolation
        .migrate(&hotel("ghost"), &common::migrator().await)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::SchemaMissing(_)), "{err:?}");

    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_migration_drops_the_schema() {
    let Some((admin, database, schemas)) = setup().await else {
        return;
    };
    let migrator = common::broken_migrator().await;
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .listener_with({
            let schemas = schemas.clone();
            move |events| Provisioner::new(schemas, events).migrator(migrator)
        })
        .build();

    assert!(tenancy.create(hotel("doomed")).await.is_err());
    let exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = 'tenant_doomed')",
    )
    .fetch_one(schemas.pool())
    .await
    .unwrap();
    assert!(!exists);

    drop(tenancy);
    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

/// The bare schema pool follows the tenant scope too, across shared connections.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bare_pool_follows_the_tenant_scope() {
    let Some((admin, database, schemas)) = setup().await else {
        return;
    };
    let migrator = common::migrator().await;
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(schemas.clone()))
        .listener_with({
            let schemas = schemas.clone();
            move |events| Provisioner::new(schemas, events).migrator(migrator)
        })
        .build();
    let pool = schemas.pool().clone();

    let ids: Vec<String> = (0..6).map(|i| format!("s{i}")).collect();
    for id in &ids {
        tenancy.create(hotel(id)).await.unwrap();
        let (pool, name) = (pool.clone(), format!("{id}-room"));
        tenancy
            .run(hotel(id), async move {
                sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
                    .bind(name)
                    .execute(&pool)
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
    }

    let mut tasks = Vec::new();
    for id in &ids {
        for _ in 0..12 {
            let (tenancy, pool, id) = (tenancy.clone(), pool.clone(), id.clone());
            tasks.push(tokio::spawn(async move {
                tenancy
                    .run(hotel(&id), async {
                        let rooms: Vec<String> = sqlx::query_scalar("SELECT name FROM rooms")
                            .fetch_all(&pool)
                            .await
                            .unwrap();
                        assert_eq!(rooms, vec![format!("{id}-room")]);
                    })
                    .await
                    .unwrap();
            }));
        }
    }
    for task in tasks {
        task.await.unwrap();
    }

    // Outside a scope, unqualified names don't resolve.
    assert!(
        sqlx::query("SELECT * FROM rooms")
            .execute(&pool)
            .await
            .is_err()
    );

    drop(tenancy);
    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn migrating_the_fleet_of_schemas() {
    use tenantry_sqlx::MigrateFleet as _;

    let Some((admin, database, schemas)) = setup().await else {
        return;
    };
    let isolation = Isolation::from(schemas.clone());
    let tenants: Vec<Hotel> = (0..4).map(|i| hotel(&format!("m{i}"))).collect();
    for tenant in &tenants {
        isolation.provision(tenant).await.unwrap();
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants(tenants)).build();

    let report = tenancy
        .for_each_tenant()
        .concurrency(4)
        .migrate(schemas.clone(), common::migrator().await)
        .await
        .unwrap();
    assert!(
        report.is_success(),
        "{:?}",
        report.failed().collect::<Vec<_>>()
    );
    assert!(report.succeeded().all(|(_, versions)| versions == &[1, 2]));

    drop(tenancy);
    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

/// One connection, so every tenant reuses the previous tenant's session.
type Session = (
    sqlx::PgPool,
    String,
    sqlx::postgres::PgConnectOptions,
    SchemaPerTenant,
    Tenancy<InMemoryStore<Hotel>>,
);

async fn single_connection() -> Option<Session> {
    let options = common::admin_options()?;
    let admin = common::admin_pool(&options).await;
    let database = format!("{}session", common::unique_prefix());
    let options = common::scratch_database(&admin, &options, &database).await;
    let schemas = SchemaPerTenant::builder(options.clone())
        .schema_prefix("tenant_")
        .max_connections(1)
        .build()
        .await
        .unwrap();
    let isolation = Isolation::from(schemas.clone());
    let migrator = common::migrator().await;
    for id in ["alpha", "beta"] {
        isolation.provision(&hotel(id)).await.unwrap();
        isolation.migrate(&hotel(id), &migrator).await.unwrap();
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants([hotel("alpha"), hotel("beta")]))
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(schemas.clone()))
        .build();
    tenancy
        .run(hotel("alpha"), async {
            let pool = TenantDb::current().unwrap().pool().await.unwrap();
            sqlx::query("INSERT INTO rooms (name) VALUES ('secret-of-alpha')")
                .execute(&pool)
                .await
                .unwrap();
        })
        .await
        .unwrap();
    Some((admin, database, options, schemas, tenancy))
}

async fn beta_rooms_after_rollback() -> (String, Vec<String>) {
    use sqlx::Connection as _;
    let db = TenantDb::current().unwrap();
    let mut conn = db.acquire().await.unwrap();
    let tx = (*conn).begin().await.unwrap();
    tx.rollback().await.unwrap();
    let path: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let rooms = sqlx::query_scalar("SELECT name FROM rooms")
        .fetch_all(&mut *conn)
        .await
        .unwrap();
    (path, rooms)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_left_open_with_raw_sql_does_not_reach_the_next_tenant() {
    let Some((admin, database, _options, schemas, tenancy)) = single_connection().await else {
        return;
    };
    tenancy
        .run(hotel("alpha"), async {
            let db = TenantDb::current().unwrap();
            let mut conn = db.acquire().await.unwrap();
            // A script that opens a transaction sqlx doesn't know about, then gives up.
            sqlx::raw_sql("BEGIN; SELECT 1")
                .execute(&mut *conn)
                .await
                .unwrap();
        })
        .await
        .unwrap();

    let (path, rooms) = tenancy
        .run(hotel("beta"), beta_rooms_after_rollback())
        .await
        .unwrap();
    assert!(path.contains("tenant_beta"), "{path}");
    assert!(rooms.is_empty(), "{rooms:?}");

    drop(tenancy);
    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn temporary_tables_and_advisory_locks_do_not_outlive_the_tenant() {
    let Some((admin, database, options, schemas, tenancy)) = single_connection().await else {
        return;
    };
    tenancy
        .run(hotel("alpha"), async {
            let pool = TenantDb::current().unwrap().pool().await.unwrap();
            let mut conn = pool.acquire().await.unwrap();
            sqlx::raw_sql(
                "CREATE TEMP TABLE report_scratch AS SELECT name FROM rooms; \
                 SELECT pg_advisory_lock(4242)",
            )
            .execute(&mut *conn)
            .await
            .unwrap();
        })
        .await
        .unwrap();

    tenancy
        .run(hotel("beta"), async {
            let pool = TenantDb::current().unwrap().pool().await.unwrap();
            let leaked = sqlx::query_scalar::<_, String>("SELECT name FROM pg_temp.report_scratch")
                .fetch_all(&pool)
                .await;
            assert!(
                leaked.is_err(),
                "beta read alpha's temporary table: {leaked:?}"
            );
        })
        .await
        .unwrap();
    // The lock was released with the session state, so another session on the same database
    // (advisory locks are per database) can take it.
    {
        use sqlx::Connection as _;
        let mut other = sqlx::PgConnection::connect_with(&options).await.unwrap();
        let free: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(4242)")
            .fetch_one(&mut other)
            .await
            .unwrap();
        assert!(free, "alpha's advisory lock outlived its session");
        other.close().await.unwrap();
    }

    drop(tenancy);
    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn reserved_names_are_refused() {
    let Some((admin, database, schemas)) = setup().await else {
        return;
    };
    let isolation = Isolation::from(schemas.clone());
    // `public` would be shared by everyone, and dropping it with the tenant destroys it.
    assert!(matches!(
        isolation.provision(&hotel_named("public")).await,
        Err(Error::InvalidName(_))
    ));
    assert!(matches!(
        isolation
            .provision(&hotel_named("tenantry_no_tenant"))
            .await,
        Err(Error::InvalidName(_))
    ));
    schemas.pool().close().await;

    // A schema in the place of the no-tenant search path would be every tenantless connection's.
    let options = common::admin_options().unwrap().database(&database);
    let mut conn = sqlx::PgConnection::connect_with(&options).await.unwrap();
    sqlx::raw_sql("CREATE SCHEMA tenantry_no_tenant")
        .execute(&mut conn)
        .await
        .unwrap();
    assert!(matches!(
        SchemaPerTenant::builder(options).build().await,
        Err(Error::Config(_))
    ));
    conn.close().await.unwrap();
    common::drop_databases(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn clean_connections_are_reused_not_reopened() {
    let Some((admin, database, _options, schemas, tenancy)) = single_connection().await else {
        return;
    };
    let backend_pid = || async {
        let db = TenantDb::current().unwrap();
        let mut tx = db.begin().await.unwrap();
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        pid
    };
    let first = tenancy.run(hotel("alpha"), backend_pid()).await.unwrap();
    for id in ["beta", "alpha", "beta"] {
        // Give the release hook time to run before the next checkout.
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        let pid = tenancy.run(hotel(id), backend_pid()).await.unwrap();
        assert_eq!(
            pid, first,
            "the connection was closed on release instead of reused"
        );
    }

    drop(tenancy);
    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn one_busy_tenant_cannot_take_every_connection() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let admin = common::admin_pool(&options).await;
    let database = format!("{}cap", common::unique_prefix());
    let options = common::scratch_database(&admin, &options, &database).await;
    let schemas = SchemaPerTenant::builder(options)
        .max_connections(3)
        .max_connections_per_tenant(2)
        .acquire_timeout(std::time::Duration::from_millis(300))
        .build()
        .await
        .unwrap();
    let isolation = Isolation::from(schemas.clone());
    for id in ["alpha", "beta"] {
        isolation.provision(&hotel(id)).await.unwrap();
    }
    let alpha = isolation.tenant_db(&hotel("alpha")).unwrap();
    let beta = isolation.tenant_db(&hotel("beta")).unwrap();

    // Alpha takes its two connections, then a third waits and gives up with TenantBusy.
    let first = alpha.acquire().await.unwrap();
    let second = alpha.begin().await.unwrap();
    let started = std::time::Instant::now();
    assert!(matches!(alpha.acquire().await, Err(Error::TenantBusy)));
    assert!(started.elapsed() < std::time::Duration::from_secs(1));

    // Beta still gets the pool's remaining connection.
    let mut conn = beta.acquire().await.unwrap();
    sqlx::query("SELECT 1").execute(&mut *conn).await.unwrap();
    drop(conn);

    // A slot freed by alpha is alpha's again.
    drop(first);
    let third = alpha.acquire().await.unwrap();
    drop((second, third));

    schemas.pool().close().await;
    common::drop_databases(&admin, &database).await;
}
