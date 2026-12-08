//! MySQL and SQLite: the same axum app on every engine tenantry supports.
//!
//! The handlers are written once, generic over the engine; only the setup differs:
//!
//! - `mysql-database`: a MySQL database per tenant;
//! - `mysql-schema`: one MySQL server, tenants selected with `USE` on a shared pool;
//! - `sqlite`: a SQLite file per tenant, in a temporary directory.
//!
//! MySQL needs the server from `docker compose up -d --wait` (or `MYSQL_URL`); SQLite needs
//! nothing:
//!
//! ```text
//! cargo run -p tenantry-examples --bin engines -- mysql-database
//! cargo run -p tenantry-examples --bin engines -- mysql-schema
//! cargo run -p tenantry-examples --bin engines -- sqlite
//! ```

// Printing is the point of an example; the workspace lint targets library code.
#![allow(clippy::print_stdout)]

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use http_body_util::BodyExt as _;
use serde::{Deserialize, Serialize};
use sqlx::{MySql, Sqlite};
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{BoxError, InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_axum::Db;
use tenantry_sqlx::generic::{Isolation, Provisioner, SqlxBootstrapper};
use tenantry_sqlx::{Backend, TenantWithDatabase};
use tenantry_tower::TenancyLayer;
use tower::ServiceExt as _;

#[derive(Clone, Serialize, Deserialize)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

impl TenantWithDatabase for Hotel {}

// ---------------------------------------------------------------------------------------------
// The application: one set of handlers for every engine.
// ---------------------------------------------------------------------------------------------
//
// An application usually picks one engine and writes `Db<MySql>` (or plain `Db` for PostgreSQL),
// with none of the `where` clauses below: they are what sqlx asks of code generic over the
// engine, and they're here only so one set of handlers serves all three setups.

/// `GET /rooms`. `Db<MySql>` or `Db<Sqlite>` is the current tenant's database on that engine.
async fn list_rooms<DB>(Db(db): Db<DB>) -> Result<String, StatusCode>
where
    DB: Backend,
    for<'c> &'c mut DB::Connection: sqlx::Executor<'c, Database = DB>,
    <DB as sqlx::Database>::Arguments: sqlx::IntoArguments<DB>,
    String: for<'r> sqlx::Decode<'r, DB> + sqlx::Type<DB>,
    for<'r> (String,): sqlx::FromRow<'r, DB::Row>,
{
    let mut conn = db
        .acquire()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    let rooms: Vec<(String,)> = sqlx::query_as("SELECT name FROM rooms ORDER BY id")
        .fetch_all(&mut *conn)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(rooms
        .into_iter()
        .map(|(name,)| name)
        .collect::<Vec<_>>()
        .join(", "))
}

/// `POST /rooms` with the room name as the body.
async fn add_room<DB>(Db(db): Db<DB>, name: String) -> Result<StatusCode, StatusCode>
where
    DB: Backend,
    for<'c> &'c mut DB::Connection: sqlx::Executor<'c, Database = DB>,
    <DB as sqlx::Database>::Arguments: sqlx::IntoArguments<DB>,
    String: for<'q> sqlx::Encode<'q, DB> + sqlx::Type<DB>,
{
    let mut tx = db
        .begin()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    sqlx::query("INSERT INTO rooms (name) VALUES (?)")
        .bind(name)
        .execute(&mut *tx)
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    tx.commit()
        .await
        .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?;
    Ok(StatusCode::CREATED)
}

/// Builds the tenancy (provisioning new tenants on `isolation`), creates two hotels, and serves
/// a few requests.
async fn run<DB>(
    isolation: Isolation<DB>,
    migrator: &'static sqlx::migrate::Migrator,
) -> Result<(), BoxError>
where
    DB: Backend,
    for<'c> &'c mut DB::Connection: sqlx::Executor<'c, Database = DB>,
    <DB as sqlx::Database>::Arguments: sqlx::IntoArguments<DB>,
    String: for<'r> sqlx::Decode<'r, DB> + for<'q> sqlx::Encode<'q, DB> + sqlx::Type<DB>,
    for<'r> (String,): sqlx::FromRow<'r, DB::Row>,
{
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel, DB>::new(isolation.clone()))
        .listener_with({
            let isolation = isolation.clone();
            move |events| Provisioner::new(isolation, events).migrator(migrator)
        })
        .build();
    for id in ["acme", "globex"] {
        tenancy.create(Hotel { id: id.parse()? }).await?;
    }

    let resolver = SubdomainResolver::new(tenancy.store().clone(), ["example.test"]);
    let app = Router::new()
        .route("/rooms", get(list_rooms::<DB>).post(add_room::<DB>))
        .layer(TenancyLayer::new(tenancy.clone(), resolver));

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

    // Remove what the example created.
    for id in ["acme", "globex"] {
        isolation.deprovision(&Hotel { id: id.parse()? }).await?;
    }
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// Setup: the only part that differs between engines.
// ---------------------------------------------------------------------------------------------

static MYSQL_MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!("./migrations_mysql");
static SQLITE_MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!("./migrations_sqlite");

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "sqlite".into());
    let mysql_url = std::env::var("MYSQL_URL")
        .unwrap_or_else(|_| "mysql://root:mysql@localhost:53306/mysql".into());

    match mode.as_str() {
        "mysql-database" => {
            let pools = tenantry_sqlx::mysql::TenantPools::builder()
                .admin_url(&mysql_url)
                .database_prefix("example_hotel_")
                .build()?;
            run::<MySql>(pools.into(), &MYSQL_MIGRATIONS).await
        }
        "mysql-schema" => {
            let schemas = tenantry_sqlx::mysql::SchemaPerTenant::builder(mysql_url.parse()?)
                .schema_prefix("example_schema_")
                .build()
                .await?;
            run::<MySql>(schemas.into(), &MYSQL_MIGRATIONS).await
        }
        "sqlite" => {
            let dir = std::env::temp_dir().join("tenantry-example-sqlite");
            let pools = tenantry_sqlx::sqlite::TenantPools::builder()
                .directory(&dir)
                .build()?;
            let result = run::<Sqlite>(pools.into(), &SQLITE_MIGRATIONS).await;
            let _ = std::fs::remove_dir_all(&dir);
            result
        }
        other => {
            Err(format!("unknown mode `{other}`: mysql-database, mysql-schema or sqlite").into())
        }
    }
}
