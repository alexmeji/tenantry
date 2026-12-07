//! Milestone 3: one Axum app, three ways to keep tenants' data apart.
//!
//! The same handlers run on top of each isolation strategy; only the setup changes:
//!
//! - `database`: a database per tenant, created and migrated when the tenant is created;
//! - `schema`: a schema per tenant in one database;
//! - `row-level`: shared tables with a `tenant_id` column, enforced by Row-Level Security.
//!
//! Tenants live in the central database (`PgTenantStore`) and are resolved by subdomain.
//! Requests are sent in-process (no network) and each response is printed. Everything the example
//! creates is removed at the end.
//!
//! Needs PostgreSQL (`docker compose up -d --wait` in the repository root), then:
//!
//! ```text
//! cargo run -p tenantry-examples --bin axum_sqlx -- database
//! cargo run -p tenantry-examples --bin axum_sqlx -- schema
//! cargo run -p tenantry-examples --bin axum_sqlx -- row-level
//! ```
//!
//! `DATABASE_URL` overrides the server (default: the docker compose one). It must be a superuser,
//! because the example creates databases and roles.

// Printing is the point of an example; the workspace lint targets library code.
#![allow(clippy::print_stdout)]

use std::path::Path;

use axum::Router;
use axum::body::Body;
use axum::http::StatusCode;
use axum::routing::{get, post};
use http::Request;
use http_body_util::BodyExt as _;
use serde::{Deserialize, Serialize};
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Executor as _};
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{BoxError, Tenancy, Tenant, TenantId};
use tenantry_sqlx::{
    Isolation, PgTenantStore, Provisioner, RowLevel, SchemaPerTenant, SqlxBootstrapper, TenantDb,
    TenantPools, TenantWithDatabase, rls,
};
use tenantry_tower::TenancyLayer;
use tower::ServiceExt as _;

const CENTRAL_DB: &str = "tenantry_example_central";
const TENANT_DB_PREFIX: &str = "tenantry_example_";
const APP_ROLE: &str = "tenantry_example_app";

#[derive(Clone, Serialize, Deserialize)]
struct Hotel {
    id: TenantId,
    name: String,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

impl TenantWithDatabase for Hotel {}

// ---------------------------------------------------------------------------------------------
// The application. Nothing here knows which isolation strategy is in use.
// ---------------------------------------------------------------------------------------------

type HandlerError = (StatusCode, String);

fn internal(err: impl std::fmt::Display) -> HandlerError {
    (StatusCode::INTERNAL_SERVER_ERROR, err.to_string())
}

async fn list_rooms() -> Result<String, HandlerError> {
    let hotel = tenantry::current_tenant::<Hotel>().map_err(internal)?;
    let db = TenantDb::current().map_err(internal)?;
    let mut conn = db.acquire().await.map_err(internal)?;
    let rooms: Vec<String> = sqlx::query_scalar("SELECT name FROM rooms ORDER BY id")
        .fetch_all(&mut *conn)
        .await
        .map_err(internal)?;
    Ok(format!("{}: rooms {rooms:?}", hotel.name))
}

async fn add_room(name: String) -> Result<StatusCode, HandlerError> {
    let db = TenantDb::current().map_err(internal)?;
    let mut tx = db.begin().await.map_err(internal)?;
    sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
        .bind(name)
        .execute(&mut *tx)
        .await
        .map_err(internal)?;
    tx.commit().await.map_err(internal)?;
    Ok(StatusCode::CREATED)
}

fn app(tenancy: Tenancy<PgTenantStore<Hotel>>) -> Router {
    let resolver = SubdomainResolver::new(tenancy.store().clone(), ["example.test"]);
    Router::new()
        .route("/rooms", get(list_rooms))
        .route("/rooms", post(add_room))
        .layer(TenancyLayer::new(tenancy, resolver))
}

// ---------------------------------------------------------------------------------------------
// Setup: the only part that differs between strategies.
// ---------------------------------------------------------------------------------------------

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "warn,sqlx::query=error".into()),
        )
        .init();

    let mode = std::env::args().nth(1).unwrap_or_else(|| "database".into());
    let admin_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:55432/postgres".into());
    let admin_options: PgConnectOptions = admin_url.parse()?;
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(admin_options.clone())
        .await?;

    cleanup(&admin).await?;
    admin
        .execute(AssertSqlSafe(format!("CREATE DATABASE {CENTRAL_DB}")))
        .await?;
    let central_options = admin_options.clone().database(CENTRAL_DB);
    let central = PgPoolOptions::new()
        .max_connections(4)
        .connect_with(central_options.clone())
        .await?;

    let store = PgTenantStore::<Hotel>::new(central.clone());
    store.setup().await?;
    let migrator = Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/migrations"
    )))
    .await?;

    let isolation: Isolation = match mode.as_str() {
        "database" => TenantPools::builder()
            .admin_options(admin_options.clone())
            .database_prefix(TENANT_DB_PREFIX)
            .global_max_connections(20)
            .per_tenant_max_connections(4)
            .build()?
            .into(),
        "schema" => SchemaPerTenant::builder(central_options.clone())
            .schema_prefix("hotel_")
            .build()
            .await?
            .into(),
        "row-level" => row_level_setup(&admin, &central, central_options.clone())
            .await?
            .into(),
        other => {
            return Err(
                format!("unknown mode `{other}`: use database, schema or row-level").into(),
            );
        }
    };
    println!("== isolation: {mode} ==\n");

    let tenancy = Tenancy::builder(store.clone())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .listener_with(move |events| Provisioner::new(isolation, events).migrator(migrator))
        .build();

    for (id, name) in [("acme", "Acme Resort"), ("globex", "Globex Inn")] {
        tenancy
            .create(Hotel {
                id: id.parse()?,
                name: name.into(),
            })
            .await?;
    }

    let app = app(tenancy.clone());
    let requests = [
        ("POST", "acme.example.test", "Ocean View 101"),
        ("POST", "acme.example.test", "Garden 102"),
        ("POST", "globex.example.test", "Penthouse"),
        ("GET", "acme.example.test", ""),
        ("GET", "globex.example.test", ""),
        ("GET", "initech.example.test", ""),
    ];
    for (method, host, body) in requests {
        let request = Request::builder()
            .method(method)
            .uri("/rooms")
            .header("host", host)
            .body(Body::from(body))?;
        let response = app.clone().oneshot(request).await?;
        let status = response.status();
        let body = response.into_body().collect().await?.to_bytes();
        println!(
            "{method:4} {host:22} -> {status} {}",
            String::from_utf8_lossy(&body)
        );
    }

    drop((app, tenancy));
    central.close().await;
    cleanup(&admin).await?;
    Ok(())
}

/// Row-level mode: the shared `rooms` table needs a tenant column and a policy, created by the
/// owner (here, the superuser), and the app must connect as a role that doesn't bypass RLS.
async fn row_level_setup(
    admin: &PgPool,
    central: &PgPool,
    central_options: PgConnectOptions,
) -> Result<RowLevel, BoxError> {
    admin
        .execute(AssertSqlSafe(format!(
            "CREATE ROLE {APP_ROLE} LOGIN PASSWORD 'example' NOSUPERUSER NOBYPASSRLS"
        )))
        .await?;
    central
        .execute(AssertSqlSafe(format!(
            "CREATE TABLE rooms (id bigserial PRIMARY KEY, tenant_id text NOT NULL, name text NOT NULL);
             {policy}
             GRANT SELECT, INSERT ON rooms TO {APP_ROLE};
             GRANT USAGE ON SEQUENCE rooms_id_seq TO {APP_ROLE};",
            policy = rls::policy_sql("rooms", "tenant_id", "text")?
        )))
        .await?;
    // Every table with a tenant column must be protected, except the central domain table.
    let unprotected = rls::audit(central, "tenant_id", &["public.tenant_domains"]).await?;
    assert!(
        unprotected.is_empty(),
        "tables without a policy: {unprotected:?}"
    );

    Ok(
        RowLevel::builder(central_options.username(APP_ROLE).password("example"))
            .build()
            .await?,
    )
}

/// Removes everything the example creates.
async fn cleanup(admin: &PgPool) -> Result<(), BoxError> {
    let databases: Vec<String> =
        sqlx::query_scalar("SELECT datname FROM pg_database WHERE starts_with(datname, $1)")
            .bind(TENANT_DB_PREFIX)
            .fetch_all(admin)
            .await?;
    for database in databases {
        admin
            .execute(AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
            )))
            .await?;
    }
    admin
        .execute(AssertSqlSafe(format!("DROP ROLE IF EXISTS {APP_ROLE}")))
        .await?;
    Ok(())
}
