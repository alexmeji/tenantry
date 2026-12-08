//! A Laravel application with a SQLite database file per tenant.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]

use std::path::{Path, PathBuf};
use std::time::Duration;

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::db::sqlx::sqlite::SqliteConnectOptions;
use laravel::db::sqlx::{ConnectOptions, Connection};
use laravel::testing::MakesHttpRequests;
use tenantry::resolve::http::HeaderResolver;
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_laravel::{Group, TenancyServiceProvider, TenantConnections};
use tenantry_tower::TenancyLayer;

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

/// A fresh directory with `central.sqlite` and a database file per tenant, each holding its own
/// name in `owner`.
async fn databases(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("tenantry-laravel-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for owner in ["central", "acme", "globex", "initech"] {
        let file = if owner == "central" {
            dir.join("central.sqlite")
        } else {
            dir.join(format!("hotel_{owner}.sqlite"))
        };
        let mut conn = SqliteConnectOptions::new()
            .filename(file)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        laravel::db::sqlx::query("CREATE TABLE owner (name TEXT NOT NULL)")
            .execute(&mut conn)
            .await
            .unwrap();
        laravel::db::sqlx::query("INSERT INTO owner (name) VALUES (?)")
            .bind(owner)
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }
    dir
}

/// Whose database the default connection reaches.
async fn owner() -> laravel::Result<String> {
    Ok(db::query!("SELECT name FROM owner")
        .scalar::<String>()
        .await?
        .unwrap_or_default())
}

/// The tenant scope, and whose database the default connection reaches.
async fn whoami() -> laravel::Result<String> {
    let tenant = tenantry::current().map_or_else(|_| "-".to_owned(), |c| c.id().to_string());
    Ok(format!("{tenant} {}", owner().await?))
}

async fn slow() -> laravel::Result<String> {
    tokio::time::sleep(Duration::from_millis(400)).await;
    owner().await
}

fn application(dir: &Path, connections: TenantConnections) -> Application {
    let store = InMemoryStore::with_tenants(["acme", "globex", "initech"].map(|s| Hotel {
        id: s.parse().unwrap(),
    }));
    let layer = TenancyLayer::builder(
        Tenancy::builder(store.clone()).build(),
        HeaderResolver::new(store, "x-tenant"),
    )
    .allow_untrusted_resolution()
    .optional()
    .build()
    .unwrap();
    let central =
        ConnectionConfig::sqlite(SqliteConnectOptions::new().filename(dir.join("central.sqlite")));

    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.database.default = "central".into();
            config
                .database
                .connections
                .insert("central".into(), central);
        })
        .with_routing(|routing, _| {
            routing.api(|route| {
                route.get("/whoami", whoami);
                route.get("/slow", slow);
            });
        })
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new(layer, connections).group(Group::Api));
        })
        .create()
}

fn connections(dir: &Path) -> tenantry_laravel::TenantConnectionsBuilder {
    TenantConnections::sqlite_files(dir, "hotel_").unwrap()
}

#[tokio::test]
async fn each_tenant_reaches_its_own_database() {
    let dir = databases("own").await;
    let app = application(&dir, connections(&dir).build().unwrap());

    for tenant in ["acme", "globex", "acme", "initech"] {
        app.get("/api/whoami")
            .header("x-tenant", tenant)
            .await
            .assert_ok()
            .assert_see(&format!("{tenant} {tenant}"));
    }
}

#[tokio::test]
async fn requests_without_a_tenant_keep_the_application_connection() {
    let dir = databases("central").await;
    let app = application(&dir, connections(&dir).build().unwrap());

    app.get("/api/whoami")
        .await
        .assert_ok()
        .assert_see("- central");
    // A tenant request in between changes nothing for the next central one.
    app.get("/api/whoami")
        .header("x-tenant", "acme")
        .await
        .assert_see("acme acme");
    app.get("/api/whoami").await.assert_see("- central");
}

#[tokio::test]
async fn unknown_tenants_get_a_404() {
    let dir = databases("unknown").await;
    let app = application(&dir, connections(&dir).build().unwrap());

    app.get("/api/whoami")
        .header("x-tenant", "umbrella")
        .await
        .assert_status(404);
}

#[tokio::test]
async fn concurrent_requests_never_see_another_tenant() {
    let dir = databases("concurrent").await;
    let app = application(
        &dir,
        connections(&dir)
            .global_max_connections(4)
            .per_tenant_max_connections(2)
            .build()
            .unwrap(),
    );

    let requests = (0..60).map(|i| {
        let tenant = ["acme", "globex", "initech"][i % 3];
        let req = app.get("/api/whoami").header("x-tenant", tenant);
        async move { (tenant, req.await) }
    });
    for (tenant, res) in futures_util::future::join_all(requests).await {
        res.assert_ok().assert_see(&format!("{tenant} {tenant}"));
    }
}

#[tokio::test]
async fn a_full_budget_evicts_the_least_recently_used_idle_connection() {
    let dir = databases("evict").await;
    let connections = connections(&dir)
        .global_max_connections(1)
        .per_tenant_max_connections(1)
        .build()
        .unwrap();
    let app = application(&dir, connections.clone());

    for tenant in ["acme", "globex", "initech", "acme"] {
        app.get("/api/whoami")
            .header("x-tenant", tenant)
            .await
            .assert_see(&format!("{tenant} {tenant}"));
        assert_eq!(connections.registered(), 1);
    }
}

#[tokio::test]
async fn a_budget_in_use_answers_503_after_the_acquire_timeout() {
    let dir = databases("exhausted").await;
    let connections = connections(&dir)
        .global_max_connections(1)
        .per_tenant_max_connections(1)
        .acquire_timeout(Duration::from_millis(50))
        .build()
        .unwrap();
    let app = application(&dir, connections);

    let busy = app.get("/api/slow").header("x-tenant", "acme");
    let blocked = async {
        tokio::time::sleep(Duration::from_millis(100)).await;
        app.get("/api/whoami").header("x-tenant", "globex").await
    };
    let (busy, blocked) = tokio::join!(busy, blocked);
    busy.assert_ok().assert_see("acme");
    blocked.assert_status(503);

    // Once the slow request is done, its connection can be evicted.
    app.get("/api/whoami")
        .header("x-tenant", "globex")
        .await
        .assert_see("globex globex");
}

#[tokio::test]
async fn missing_tenant_files_are_not_created() {
    let dir = databases("missing").await;
    std::fs::remove_file(dir.join("hotel_initech.sqlite")).unwrap();
    let app = application(&dir, connections(&dir).build().unwrap());

    app.get("/api/whoami")
        .header("x-tenant", "initech")
        .await
        .assert_status(500);
    assert!(!dir.join("hotel_initech.sqlite").exists());
}

/// Sessions read and write their store outside the tenant scope: `StartSession` runs before the
/// tenancy middleware in the `web` group, so a database session store that names no connection
/// still uses the application's.
#[tokio::test]
async fn database_sessions_stay_on_the_application_connection() {
    use laravel::config::session::Driver;
    use laravel::crypt::{Cipher, Encrypter};
    use laravel::http::Request;

    let dir = databases("sessions").await;
    let central = dir.join("central.sqlite");
    let mut conn = SqliteConnectOptions::new()
        .filename(&central)
        .connect()
        .await
        .unwrap();
    laravel::db::sqlx::query(
        "CREATE TABLE sessions (id VARCHAR(255) NOT NULL PRIMARY KEY, user_id BIGINT NULL, \
         ip_address VARCHAR(45) NULL, user_agent TEXT NULL, payload TEXT NOT NULL, \
         last_activity TIMESTAMP(6) NOT NULL)",
    )
    .execute(&mut conn)
    .await
    .unwrap();

    let store = InMemoryStore::with_tenants(["acme"].map(|s| Hotel {
        id: s.parse().unwrap(),
    }));
    let layer = TenancyLayer::builder(
        Tenancy::builder(store.clone()).build(),
        HeaderResolver::new(store, "x-tenant"),
    )
    .allow_untrusted_resolution()
    .build()
    .unwrap();
    let connections = connections(&dir).build().unwrap();
    let central_config = ConnectionConfig::sqlite(SqliteConnectOptions::new().filename(&central));
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            config.app.key = Some(Encrypter::generate_key(Cipher::Aes256Cbc));
            config.database.default = "central".into();
            config
                .database
                .connections
                .insert("central".into(), central_config);
            config.session.driver = Driver::Database;
            config.session.connection = None;
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/visit", |request: Request| async move {
                    request.session()?.put("visited", true);
                    owner().await
                });
            });
        })
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new(layer, connections));
        })
        .create();

    app.get("/visit")
        .header("x-tenant", "acme")
        .await
        .assert_ok()
        .assert_see("acme");

    let sessions: i64 = laravel::db::sqlx::query_scalar("SELECT COUNT(*) FROM sessions")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(
        sessions, 1,
        "the session was written to the application's database"
    );
}
