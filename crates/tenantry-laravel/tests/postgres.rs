//! A Laravel application on PostgreSQL: a database, a schema, or Row-Level Security per tenant.
//!
//! Needs `TENANTRY_TEST_DATABASE_URL` (a superuser URL, see `docker-compose.yml`). Without it the
//! tests are skipped, unless `TENANTRY_REQUIRE_DB=1`.

#![cfg(all(feature = "postgres", feature = "sqlite"))]
#![allow(clippy::unwrap_used)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::db::sqlx::postgres::PgConnectOptions;
use laravel::db::sqlx::{AssertSqlSafe, ConnectOptions, Connection, PgConnection};
use laravel::testing::MakesHttpRequests;
use tenantry::resolve::http::HeaderResolver;
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_laravel::{Error, Group, TenancyServiceProvider, TenantConnections};
use tenantry_tower::TenancyLayer;

const TENANTS: [&str; 2] = ["acme", "globex"];

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fn admin_url() -> Option<String> {
    match std::env::var("TENANTRY_TEST_DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) => {
            assert!(
                std::env::var_os("TENANTRY_REQUIRE_DB").is_none(),
                "TENANTRY_REQUIRE_DB is set but TENANTRY_TEST_DATABASE_URL is not"
            );
            eprintln!("skipping: TENANTRY_TEST_DATABASE_URL is not set");
            None
        }
    }
}

/// A name prefix unique to this test run.
fn unique_prefix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("tl{:x}{n}_", (nanos ^ std::process::id()) & 0xff_ffff)
}

async fn connect(url: &str) -> PgConnection {
    url.parse::<PgConnectOptions>()
        .unwrap()
        .connect()
        .await
        .unwrap()
}

async fn run(conn: &mut PgConnection, sql: String) {
    laravel::db::sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(conn)
        .await
        .unwrap();
}

/// Every row of `owner` the default connection can see.
async fn owners() -> laravel::Result<String> {
    let tenant = tenantry::current().map_or_else(|_| "-".to_owned(), |c| c.id().to_string());
    let seen = db::query!("SELECT string_agg(name, ',' ORDER BY name) FROM owner")
        .scalar::<String>()
        .await?
        .unwrap_or_default();
    Ok(format!("{tenant} {seen}"))
}

fn application(connections: TenantConnections) -> Application {
    let store = InMemoryStore::with_tenants(TENANTS.map(|s| Hotel {
        id: s.parse().unwrap(),
    }));
    let layer = TenancyLayer::builder(
        Tenancy::builder(store.clone()).build(),
        HeaderResolver::new(store, "x-tenant"),
    )
    .allow_untrusted_resolution()
    .build()
    .unwrap();

    Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.database.default = "central".into();
            config
                .database
                .connections
                .insert("central".into(), ConnectionConfig::new("sqlite::memory:"));
        })
        .with_routing(|routing, _| {
            routing.api(|route| {
                route.get("/owners", owners);
            });
        })
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new(layer, connections).group(Group::Api));
        })
        .create()
}

async fn each_tenant_sees_only_its_rows(app: &Application) {
    for tenant in ["acme", "globex", "acme"] {
        app.get("/api/owners")
            .header("x-tenant", tenant)
            .await
            .assert_ok()
            .assert_see(&format!("{tenant} {tenant}"));
    }
    let requests = (0..40).map(|i| {
        let tenant = TENANTS[i % 2];
        let req = app.get("/api/owners").header("x-tenant", tenant);
        async move { (tenant, req.await) }
    });
    for (tenant, res) in futures_util::future::join_all(requests).await {
        res.assert_ok().assert_see(&format!("{tenant} {tenant}"));
    }
}

#[tokio::test]
async fn database_per_tenant() {
    let Some(url) = admin_url() else { return };
    let prefix = unique_prefix();
    let mut admin = connect(&url).await;
    for tenant in TENANTS {
        run(&mut admin, format!("CREATE DATABASE {prefix}{tenant}")).await;
        let mut base: PgConnectOptions = url.parse().unwrap();
        base = base.database(&format!("{prefix}{tenant}"));
        let mut conn = base.connect().await.unwrap();
        run(
            &mut conn,
            format!("CREATE TABLE owner (name text); INSERT INTO owner VALUES ('{tenant}')"),
        )
        .await;
        conn.close().await.unwrap();
    }

    let connections = TenantConnections::postgres_database(&url, &prefix)
        .unwrap()
        .global_max_connections(2)
        .per_tenant_max_connections(1)
        .build()
        .unwrap();
    let app = application(connections.clone());
    each_tenant_sees_only_its_rows(&app).await;

    // Closed and unregistered, so the databases can be dropped.
    app.scope(async || {
        for tenant in TENANTS {
            assert!(connections.forget(&tenant.parse().unwrap()));
        }
    })
    .await;
    for tenant in TENANTS {
        run(
            &mut admin,
            format!("DROP DATABASE {prefix}{tenant} WITH (FORCE)"),
        )
        .await;
    }
}

#[tokio::test]
async fn schema_per_tenant() {
    let Some(url) = admin_url() else { return };
    let prefix = unique_prefix();
    let mut admin = connect(&url).await;
    for tenant in TENANTS {
        run(
            &mut admin,
            format!(
                "CREATE SCHEMA {prefix}{tenant}; \
                 CREATE TABLE {prefix}{tenant}.owner (name text); \
                 INSERT INTO {prefix}{tenant}.owner VALUES ('{tenant}')"
            ),
        )
        .await;
    }

    let connections = TenantConnections::postgres_schema(&url, &prefix)
        .unwrap()
        .build()
        .unwrap();
    let app = application(connections);
    each_tenant_sees_only_its_rows(&app).await;

    for tenant in TENANTS {
        run(&mut admin, format!("DROP SCHEMA {prefix}{tenant} CASCADE")).await;
    }
}

#[tokio::test]
async fn row_level_security() {
    let Some(url) = admin_url() else { return };
    let prefix = unique_prefix();
    let role = format!("{prefix}app");
    let database = format!("{prefix}rls");
    let mut admin = connect(&url).await;
    run(&mut admin, format!("CREATE DATABASE {database}")).await;
    run(
        &mut admin,
        format!("CREATE ROLE {role} LOGIN PASSWORD '{role}' NOSUPERUSER NOBYPASSRLS"),
    )
    .await;

    let superuser: PgConnectOptions = url.parse().unwrap();
    let superuser = superuser.database(&database);
    let mut conn = superuser.connect().await.unwrap();
    let policy = tenantry_postgres::rls::policy_sql("owner", "tenant_id", "text").unwrap();
    run(
        &mut conn,
        format!(
            "CREATE TABLE owner (tenant_id text NOT NULL, name text NOT NULL); \
             INSERT INTO owner VALUES ('acme', 'acme'), ('globex', 'globex'); \
             {policy}; \
             GRANT SELECT ON owner TO {role}"
        ),
    )
    .await;
    conn.close().await.unwrap();

    let app_url = superuser
        .clone()
        .username(&role)
        .password(&role)
        .to_url_lossy()
        .to_string();
    let app_url = app_url.replace(&format!("{role}@"), &format!("{role}:{role}@"));
    let connections = TenantConnections::postgres_row_level(&app_url)
        .unwrap()
        .build()
        .unwrap();
    let app = application(connections.clone());
    app.scope(async || connections.verify_role().await)
        .await
        .unwrap();
    each_tenant_sees_only_its_rows(&app).await;

    // As a superuser, the policies would isolate nothing: the application refuses to boot.
    let superuser_url = superuser.to_url_lossy().to_string();
    let as_superuser = TenantConnections::postgres_row_level(&superuser_url)
        .unwrap()
        .build()
        .unwrap();
    let boot = tokio::spawn(async move {
        application(as_superuser)
            .get("/api/owners")
            .header("x-tenant", "acme")
            .await;
    })
    .await
    .unwrap_err();
    let panic = boot.into_panic();
    let message = panic
        .downcast_ref::<String>()
        .map(String::as_str)
        .unwrap_or_default();
    assert!(
        message.contains(&Error::RoleBypassesRls.to_string()),
        "{message}"
    );

    drop(app);
    run(&mut admin, format!("DROP DATABASE {database} WITH (FORCE)")).await;
    run(&mut admin, format!("DROP ROLE {role}")).await;
}
