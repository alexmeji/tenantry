//! Schema-per-tenant against PostgreSQL.

#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel};
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::{Error, Isolation, Provisioner, SchemaPerTenant, SqlxBootstrapper, TenantDb};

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
