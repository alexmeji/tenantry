//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.

#![cfg(all(feature = "postgres", feature = "mysql", feature = "sqlite"))]
#![allow(clippy::unwrap_used)]
#![allow(unreachable_pub)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::db::sqlx::postgres::PgConnectOptions;
use laravel::db::sqlx::{AssertSqlSafe, ConnectOptions, Connection, PgConnection};
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_laravel::{TenantConnections, TenantProvisioner};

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

fn hotel(id: &str) -> Hotel {
    Hotel {
        id: id.parse().unwrap(),
    }
}

fn unique_prefix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("sr{:x}{n}_", (nanos ^ std::process::id()) & 0xff_ffff)
}

fn app_with(extra: impl FnOnce(&mut laravel::config::Config) + Send + 'static) -> Application {
    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "central".into();
            config
                .database
                .connections
                .insert("central".into(), ConnectionConfig::new("sqlite::memory:"));
            extra(config);
        })
        .create()
}

fn temp_dir(test: &str) -> std::path::PathBuf {
    let dir = std::env::temp_dir().join(format!("tenantry-secrev-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

async fn exec(sql: &str) {
    db::default_connection()
        .unwrap()
        .query(AssertSqlSafe(sql.to_owned()))
        .statement()
        .await
        .unwrap();
}

async fn strings(sql: &str) -> laravel::Result<Vec<String>> {
    Ok(db::default_connection()?
        .query(AssertSqlSafe(sql.to_owned()))
        .select_as::<(String,)>()
        .await?
        .into_iter()
        .map(|(s,)| s)
        .collect())
}

/// Finding: inside tenant A's connection scope, `Tenancy::run(B, ...)` switches
/// `tenantry::current()` to B but the default connection stays A's.
#[tokio::test]
async fn nested_tenancy_run_does_not_reach_the_outer_tenants_database() {
    let dir = temp_dir("nested");
    let connections = TenantConnections::sqlite_files(&dir, "hotel_")
        .unwrap()
        .create_missing_files()
        .build()
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .listener(connections.guard())
        .build();
    let app = app_with(|_| {});

    let (bare, switched) = app
        .scope(async move || {
            for id in ["acme", "globex"] {
                tenancy
                    .run(
                        hotel(id),
                        connections.scope(async {
                            exec("CREATE TABLE secrets (v TEXT)").await;
                            exec(&format!("INSERT INTO secrets VALUES ('{id}-secret')")).await;
                        }),
                    )
                    .await
                    .unwrap()
                    .unwrap();
            }
            // A request of acme, in which some code runs work as globex.
            tenancy
                .run(
                    hotel("acme"),
                    connections.scope(async {
                        // A bare `Tenancy::run` would keep acme's default connection: refused.
                        let bare = tenancy
                            .run(hotel("globex"), strings("SELECT v FROM secrets"))
                            .await
                            .map(|rows| rows.unwrap());
                        // `TenantConnections::run` switches the connection too.
                        let switched = connections
                            .run(&tenancy, hotel("globex"), strings("SELECT v FROM secrets"))
                            .await
                            .unwrap()
                            .unwrap();
                        (bare, switched)
                    }),
                )
                .await
                .unwrap()
                .unwrap()
        })
        .await;

    assert!(bare.is_err(), "a bare nested Tenancy::run ran: {bare:?}");
    assert_eq!(switched, ["globex-secret"]);
}

async fn pg(url: &str) -> PgConnection {
    url.parse::<PgConnectOptions>()
        .unwrap()
        .connect()
        .await
        .unwrap()
}

async fn pg_run(conn: &mut PgConnection, sql: String) {
    laravel::db::sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(conn)
        .await
        .unwrap();
}

/// A database of its own, so `public` is ours to use.
async fn own_database(prefix: &str) -> Option<(String, PgConnection, String)> {
    let url = std::env::var("TENANTRY_TEST_DATABASE_URL").ok()?;
    let mut admin = pg(&url).await;
    let database = format!("{prefix}db");
    pg_run(&mut admin, format!("CREATE DATABASE {database}")).await;
    let base: PgConnectOptions = url.parse().unwrap();
    let db_url = base.database(&database).to_url_lossy().to_string();
    // `to_url_lossy` drops nothing we need except possibly the password; rebuild from the env URL.
    let db_url = match url.rsplit_once('/') {
        Some((head, _)) => format!("{head}/{database}"),
        None => db_url,
    };
    Some((db_url, admin, database))
}

/// Finding: with `extra_search_path(["public"])`, migrating a tenant whose schema doesn't exist
/// (a typo on `tenantry:migrate`, a tenant mid-creation, a record whose schema was dropped)
/// creates the tenant tables and the `migrations` table in `public`. Every tenant provisioned
/// afterwards finds `public.migrations`, skips its migrations, and reads and writes
/// `public.rooms`: tenants share one table.
#[tokio::test]
async fn schema_with_public_never_migrates_into_public_or_shares_tables() {
    let prefix = unique_prefix();
    let Some((url, mut admin, database)) = own_database(&prefix).await else {
        return;
    };
    let connections = TenantConnections::postgres_schema(&url, "tenant_")
        .unwrap()
        .extra_search_path(["public"])
        .unwrap()
        .build()
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .spawner(tenantry_laravel::spawn)
        .listener_with({
            let connections = connections.clone();
            move |events| {
                TenantProvisioner::new(connections, events).migrations(tenant_migrations())
            }
        })
        .build();
    let app = app_with(|_| {});

    let (ghost, globex_sees) = app
        .scope(async move || {
            // `tenantry:migrate ghost`: no such tenant, no such schema.
            let ghost = connections
                .migrate(&"ghost".parse().unwrap(), &tenant_migrations())
                .await
                .map_err(|err| err.to_string());

            for id in ["acme", "globex"] {
                tenancy.create(hotel(id)).await.unwrap();
            }
            tenancy
                .run(
                    hotel("acme"),
                    connections.scope(async {
                        let _ = db::default_connection()
                            .unwrap()
                            .query(AssertSqlSafe(
                                "INSERT INTO rooms (name) VALUES ('acme-private')".to_owned(),
                            ))
                            .statement()
                            .await;
                    }),
                )
                .await
                .unwrap()
                .unwrap();
            let globex_sees = tenancy
                .run(
                    hotel("globex"),
                    connections
                        .scope(async { strings("SELECT name FROM rooms ORDER BY id").await }),
                )
                .await
                .unwrap()
                .unwrap();
            for id in ["acme", "globex"] {
                connections.forget(&id.parse().unwrap());
            }
            (ghost, globex_sees)
        })
        .await;
    drop(app);

    let mut conn = pg(&url).await;
    let public_tables: Vec<(String,)> = laravel::db::sqlx::query_as(
        "SELECT tablename::text FROM pg_tables WHERE schemaname = 'public' ORDER BY 1",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    pg_run(&mut admin, format!("DROP DATABASE {database} WITH (FORCE)")).await;

    eprintln!("migrate(ghost) = {ghost:?}");
    eprintln!("tables in public = {public_tables:?}");
    eprintln!("globex sees rooms = {globex_sees:?}");
    assert!(
        public_tables.is_empty(),
        "tenant migrations created tables in public: {public_tables:?}"
    );
    let rows = globex_sees.unwrap_or_default();
    assert!(
        !rows.iter().any(|name| name == "acme-private"),
        "globex read acme's row: {rows:?}"
    );
}

/// Finding: with the central application's own `migrations` table in `public` and
/// `extra_search_path(["public"])`, the tenant migrator keeps its books in `public.migrations`:
/// only the first tenant is ever migrated.
#[tokio::test]
async fn schema_with_public_migrates_every_tenant() {
    let prefix = unique_prefix();
    let Some((url, mut admin, database)) = own_database(&prefix).await else {
        return;
    };
    let connections = TenantConnections::postgres_schema(&url, "tenant_")
        .unwrap()
        .extra_search_path(["public"])
        .unwrap()
        .build()
        .unwrap();
    // What the central application's own `migrate` leaves in `public`.
    let mut central = pg(&url).await;
    pg_run(
        &mut central,
        "CREATE TABLE public.migrations (id serial PRIMARY KEY, migration varchar(255) NOT NULL, \
         batch integer NOT NULL); \
         INSERT INTO public.migrations (migration, batch) VALUES ('2025_01_01_000000_create_users_table', 1)"
            .to_owned(),
    )
    .await;
    central.close().await.unwrap();
    let app = app_with(|_| {});
    let (first, second) = app
        .scope(async move || {
            let mut out = Vec::new();
            for id in ["acme", "globex"] {
                let id: TenantId = id.parse().unwrap();
                connections.create_storage(&id).await.unwrap();
                out.push(
                    connections
                        .migrate(&id, &tenant_migrations())
                        .await
                        .unwrap(),
                );
                connections.forget(&id);
            }
            (out.remove(0), out.remove(0))
        })
        .await;
    drop(app);
    let mut conn = pg(&url).await;
    let tables: Vec<(String, String)> = laravel::db::sqlx::query_as(
        "SELECT schemaname::text, tablename::text FROM pg_tables \
         WHERE schemaname IN ('public', 'tenant_acme', 'tenant_globex') ORDER BY 1, 2",
    )
    .fetch_all(&mut conn)
    .await
    .unwrap();
    conn.close().await.unwrap();
    pg_run(&mut admin, format!("DROP DATABASE {database} WITH (FORCE)")).await;
    eprintln!("tables = {tables:?}");
    assert_eq!(first.len(), 2);
    assert_eq!(second.len(), 2, "the second tenant ran no migrations");
}

/// Finding: `sqlite_files` with a relative directory. Connections resolve it against the
/// application's base path; `create_storage` and `drop_storage` against the process's working
/// directory. Deleting a tenant leaves its real database file behind.
#[tokio::test]
async fn sqlite_relative_directory_drops_the_file_the_connection_used() {
    let base = temp_dir("relative-base");
    std::fs::create_dir_all(base.join("tenants")).unwrap();
    let cwd_dir = std::path::PathBuf::from(format!("target/secrev-tenants-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&cwd_dir);
    std::fs::create_dir_all(&cwd_dir).unwrap();
    // The same relative path under the base path.
    std::fs::create_dir_all(base.join(&cwd_dir)).unwrap();

    let connections = TenantConnections::sqlite_files(&cwd_dir, "hotel_")
        .unwrap()
        .create_missing_files()
        .build()
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();
    let base_for_app = base.clone();
    let app = app_with(move |config| config.app.base_path = base_for_app);
    app.scope(async move || {
        let id: TenantId = "acme".parse().unwrap();
        connections.create_storage(&id).await.unwrap();
        tenancy
            .run(
                hotel("acme"),
                connections.scope(async {
                    exec("CREATE TABLE secrets (v TEXT)").await;
                    exec("INSERT INTO secrets VALUES ('acme-secret')").await;
                }),
            )
            .await
            .unwrap()
            .unwrap();
        connections.drop_storage(&id).await.unwrap();
    })
    .await;
    drop(app);

    let provisioned = cwd_dir.join("hotel_acme.sqlite");
    let used = base.join(&cwd_dir).join("hotel_acme.sqlite");
    let used_exists = used.exists();
    let used_len = std::fs::metadata(&used).map(|m| m.len()).unwrap_or(0);
    eprintln!(
        "provisioned file {} exists={}, connection's file {} exists={} ({} bytes)",
        provisioned.display(),
        provisioned.exists(),
        used.display(),
        used_exists,
        used_len
    );
    let _ = std::fs::remove_dir_all(&cwd_dir);
    assert!(
        !used_exists,
        "drop_storage left the tenant's data file behind: {}",
        used.display()
    );
}

/// Finding: on MySQL the migration lock is `GET_LOCK`, a session lock. When `migrate` fails
/// between taking the lock and releasing it (here: the budget is exhausted), the transaction is
/// dropped but the session keeps the lock, and goes back to the admin pool with it.
#[tokio::test]
async fn mysql_migration_lock_is_released_when_migrate_fails() {
    let Ok(url) = std::env::var("TENANTRY_TEST_MYSQL_URL") else {
        return;
    };
    let prefix = unique_prefix();
    let connections = TenantConnections::mysql_database(&url, &prefix)
        .unwrap()
        .global_max_connections(1)
        .per_tenant_max_connections(1)
        .acquire_timeout(Duration::from_millis(200))
        .build()
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();
    let server = ConnectionConfig::new(url.clone());
    let app = app_with(move |config| {
        config.database.connections.insert("server".into(), server);
    });
    let lock_name = format!("tenantry.migrate.{prefix}acme");
    let (failed, free_after) = app
        .scope(async move || {
            let acme: TenantId = "acme".parse().unwrap();
            let globex: TenantId = "globex".parse().unwrap();
            connections.create_storage(&acme).await.unwrap();
            connections.create_storage(&globex).await.unwrap();
            // globex holds the whole budget while acme's migration starts.
            let failed = tenancy
                .run(
                    hotel("globex"),
                    connections.scope(async {
                        connections
                            .migrate(&acme, &tenant_migrations())
                            .await
                            .map_err(|err| err.to_string())
                    }),
                )
                .await
                .unwrap()
                .unwrap();
            tokio::time::sleep(Duration::from_millis(300)).await;
            // Another application instance: is the lock free?
            let free: Option<i64> = db::connection("server")
                .unwrap()
                .query(AssertSqlSafe(format!("SELECT IS_FREE_LOCK('{lock_name}')")))
                .scalar::<i64>()
                .await
                .unwrap();
            connections.drop_storage(&acme).await.unwrap();
            connections.drop_storage(&globex).await.unwrap();
            (failed, free)
        })
        .await;
    eprintln!("migrate = {failed:?}, IS_FREE_LOCK = {free_after:?}");
    assert!(failed.is_err(), "expected the budget to be exhausted");
    assert_eq!(
        free_after,
        Some(1),
        "the migration lock is still held after migrate returned an error"
    );
}

/// Finding: `GET_LOCK` names are limited to 64 characters on MySQL; `tenantry.migrate.` plus a
/// valid name (up to 63 bytes) is up to 80.
#[tokio::test]
async fn mysql_migrates_a_tenant_with_a_long_id() {
    let Ok(url) = std::env::var("TENANTRY_TEST_MYSQL_URL") else {
        return;
    };
    let prefix = unique_prefix();
    let connections = TenantConnections::mysql_database(&url, &prefix)
        .unwrap()
        .build()
        .unwrap();
    let app = app_with(|_| {});
    let result = app
        .scope(async move || {
            let id: TenantId = "a".repeat(63 - prefix.len()).parse().unwrap();
            connections.create_storage(&id).await.unwrap();
            let result = connections
                .migrate(&id, &tenant_migrations())
                .await
                .map_err(|err| err.to_string());
            connections.drop_storage(&id).await.unwrap();
            result
        })
        .await;
    eprintln!("migrate = {result:?}");
    assert!(result.is_ok(), "{result:?}");
}
