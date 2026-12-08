//! Provisioning and migrating tenants on PostgreSQL (a database or a schema each) and MySQL (a
//! database each), including the migration lock between application instances.
//!
//! Needs `TENANTRY_TEST_DATABASE_URL` and `TENANTRY_TEST_MYSQL_URL` (see `docker-compose.yml`).
//! Without them the tests are skipped, unless `TENANTRY_REQUIRE_DB=1`.

#![cfg(all(feature = "postgres", feature = "mysql"))]
#![allow(clippy::unwrap_used)]
// The `migrations!` files have a `pub` `migrate`, as Laravel requires.
#![allow(unreachable_pub)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId, TenantStore as _};
use tenantry_laravel::{TenantConnections, TenantConnectionsBuilder, TenantProvisioner};

laravel::db::migrations!(fn tenant_migrations = "tests/tenant_migrations");

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fn url(var: &str) -> Option<String> {
    match std::env::var(var) {
        Ok(url) => Some(url),
        Err(_) => {
            assert!(
                std::env::var_os("TENANTRY_REQUIRE_DB").is_none(),
                "TENANTRY_REQUIRE_DB is set but {var} is not"
            );
            eprintln!("skipping: {var} is not set");
            None
        }
    }
}

fn unique_prefix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("tp{:x}{n}_", (nanos ^ std::process::id()) & 0xff_ffff)
}

/// Whether `exists_sql` finds a row, on a connection to the server itself.
async fn exists(exists_sql: &str) -> bool {
    db::connection("server")
        .unwrap()
        .query(db::sqlx::AssertSqlSafe(exists_sql.to_owned()))
        .scalar::<i32>()
        .await
        .unwrap()
        .is_some()
}

/// Creates two tenants and checks their migrated data, migrates a fresh tenant from two
/// "instances" at once, then deletes the tenants and checks their storage is gone.
async fn provision(
    builder: TenantConnectionsBuilder,
    server: ConnectionConfig,
    exists_sql: impl Fn(&str) -> String,
) {
    let connections = builder.build().unwrap();
    let store = InMemoryStore::<Hotel>::new();
    let tenancy = Tenancy::builder(store)
        .spawner(tenantry_laravel::spawn)
        .listener_with({
            let connections = connections.clone();
            move |events| {
                TenantProvisioner::new(connections, events)
                    .migrations(tenant_migrations())
                    .drop_storage_on_delete()
            }
        })
        .build();
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "central".into();
            config
                .database
                .connections
                .insert("central".into(), ConnectionConfig::new("sqlite::memory:"));
            config.database.connections.insert("server".into(), server);
        })
        .create();

    app.scope(async move || {
        for id in ["acme", "globex"] {
            tenancy
                .create(Hotel {
                    id: id.parse().unwrap(),
                })
                .await
                .unwrap();
        }
        for id in ["acme", "globex"] {
            let hotel = tenancy
                .store()
                .find(&id.parse().unwrap())
                .await
                .unwrap()
                .unwrap();
            let rooms = tenancy
                .run(
                    hotel,
                    connections.scope(async {
                        db::query!("SELECT COUNT(*) FROM rooms")
                            .scalar::<i64>()
                            .await
                            .unwrap()
                    }),
                )
                .await
                .unwrap()
                .unwrap();
            assert_eq!(rooms, Some(1), "{id}: one room, from the second migration");
        }

        // Two instances migrating a fresh tenant at once: the lock makes one wait, so each
        // migration runs exactly once and neither fails.
        let initech: TenantId = "initech".parse().unwrap();
        assert!(connections.create_storage(&initech).await.unwrap());
        let migrations = tenant_migrations();
        let (a, b) = laravel::task::join!(
            connections.migrate(&initech, &migrations),
            connections.migrate(&initech, &migrations)
        );
        let (a, b) = (a.unwrap(), b.unwrap());
        let mut ran = [a, b].concat();
        ran.sort();
        assert_eq!(
            ran,
            [
                "2026_01_01_000000_create_rooms_table",
                "2026_01_02_000000_add_the_first_room"
            ]
        );
        connections.drop_storage(&initech).await.unwrap();

        for id in ["acme", "globex"] {
            let id: TenantId = id.parse().unwrap();
            let sql = exists_sql(&connections.storage_name(&id).unwrap().unwrap());
            assert!(exists(&sql).await, "{id}'s storage exists");
            tenancy.delete(&id).await.unwrap();
            assert!(!exists(&sql).await, "{id}'s storage is dropped");
        }
        assert_eq!(connections.registered(), 0);
    })
    .await;
}

#[tokio::test]
async fn postgres_database_per_tenant() {
    let Some(url) = url("TENANTRY_TEST_DATABASE_URL") else {
        return;
    };
    let prefix = unique_prefix();
    provision(
        TenantConnections::postgres_database(&url, &prefix).unwrap(),
        ConnectionConfig::new(url.clone()),
        |name| format!("SELECT 1 FROM pg_database WHERE datname = '{name}'"),
    )
    .await;
}

#[tokio::test]
async fn postgres_schema_per_tenant() {
    let Some(url) = url("TENANTRY_TEST_DATABASE_URL") else {
        return;
    };
    let prefix = unique_prefix();
    provision(
        TenantConnections::postgres_schema(&url, &prefix).unwrap(),
        ConnectionConfig::new(url.clone()),
        |name| format!("SELECT 1 FROM pg_namespace WHERE nspname = '{name}'"),
    )
    .await;
}

#[tokio::test]
async fn mysql_database_per_tenant() {
    let Some(url) = url("TENANTRY_TEST_MYSQL_URL") else {
        return;
    };
    let prefix = unique_prefix();
    provision(
        TenantConnections::mysql_database(&url, &prefix).unwrap(),
        ConnectionConfig::new(url.clone()),
        |name| format!("SELECT 1 FROM information_schema.schemata WHERE schema_name = '{name}'"),
    )
    .await;
}
