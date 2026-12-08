//! A Laravel for Rust application with a SQLite database per hotel.
//!
//! ```sh
//! cargo run -p tenantry-laravel --example hotels --features sqlite
//! curl -H 'Host: acme.localhost' http://127.0.0.1:3000/api/rooms
//! curl -H 'Host: globex.localhost' http://127.0.0.1:3000/api/rooms
//! curl -H 'Host: umbrella.localhost' http://127.0.0.1:3000/api/rooms   # 404: no such hotel
//! ```
//!
//! The `/api/rooms` handler has no tenant code at all: it queries the default connection, which for
//! each request is that hotel's database.

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::db::sqlx::sqlite::SqliteConnectOptions;
use laravel::db::sqlx::{ConnectOptions, Connection};
use laravel::http::Json;
use tenantry::resolve::http::SubdomainResolver;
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

#[derive(db::FromRow, serde::Serialize)]
struct Room {
    number: i64,
    kind: String,
}

/// Plain Laravel: no tenant in sight.
async fn rooms() -> laravel::Result<Json<Vec<Room>>> {
    Ok(Json(
        db::query!("SELECT number, kind FROM rooms ORDER BY number")
            .select_as::<Room>()
            .await?,
    ))
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    // A database file per hotel, each with its own rooms.
    let dir = std::env::temp_dir().join("tenantry-laravel-hotels");
    std::fs::create_dir_all(&dir)?;
    for (hotel, rooms) in [
        ("acme", "(101, 'single'), (102, 'double')"),
        ("globex", "(1, 'suite')"),
    ] {
        let file = dir.join(format!("hotel_{hotel}.sqlite"));
        let _ = std::fs::remove_file(&file);
        let mut conn = SqliteConnectOptions::new()
            .filename(file)
            .create_if_missing(true)
            .connect()
            .await?;
        laravel::db::sqlx::raw_sql(laravel::db::sqlx::AssertSqlSafe(format!(
            "CREATE TABLE rooms (number INTEGER NOT NULL, kind TEXT NOT NULL); \
             INSERT INTO rooms VALUES {rooms}"
        )))
        .execute(&mut conn)
        .await?;
        conn.close().await?;
    }

    // The hotels. A real application would use a database-backed store (tenantry-sqlx has one).
    let store = InMemoryStore::with_tenants(["acme", "globex"].map(|id| Hotel {
        id: id.parse().expect("valid id"),
    }));
    let tenancy = Tenancy::builder(store.clone()).build();
    let layer = TenancyLayer::new(tenancy, SubdomainResolver::new(store, ["localhost"]));
    let connections = TenantConnections::sqlite_files(&dir, "hotel_")?
        .global_max_connections(20)
        .per_tenant_max_connections(2)
        .build()?;

    let app = Application::configure()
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
                route.get("/rooms", rooms);
            });
        })
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new(layer, connections).group(Group::Api));
        })
        .create();

    app.serve("127.0.0.1:3000").await?;
    Ok(())
}
