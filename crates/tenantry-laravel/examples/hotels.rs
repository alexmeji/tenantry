//! A Laravel for Rust application with a SQLite database per hotel, created and migrated when
//! the hotel is.
//!
//! ```sh
//! cargo run -p tenantry-laravel --example hotels --features sqlite
//! curl -H 'Host: acme.localhost' http://127.0.0.1:3000/api/rooms
//! curl -H 'Host: globex.localhost' http://127.0.0.1:3000/api/rooms
//! curl -H 'Host: umbrella.localhost' http://127.0.0.1:3000/api/rooms   # 404: no such hotel
//! ```
//!
//! The `/api/rooms` handler has no tenant code at all: it queries the default connection, which
//! for each request is that hotel's database.

// The tenant migrations have a `pub` `migrate`, as Laravel requires.
#![allow(unreachable_pub)]

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::http::Json;
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_laravel::{Group, TenancyServiceProvider, TenantConnections, TenantProvisioner};
use tenantry_tower::TenancyLayer;

// The hotels' own migrations, apart from the application's.
laravel::db::migrations!(fn tenant_migrations = "examples/tenant_migrations");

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
    let dir = std::env::temp_dir().join("tenantry-laravel-hotels");
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir)?;

    // A database file per hotel, `hotel_{id}.sqlite`, under a budget of 20 connections.
    let connections = TenantConnections::sqlite_files(&dir, "hotel_")?
        .global_max_connections(20)
        .per_tenant_max_connections(2)
        .build()?;

    // The hotels. A real application would use a database-backed store (tenantry-sqlx has one).
    let store = InMemoryStore::<Hotel>::new();
    let tenancy = Tenancy::builder(store.clone())
        // Creation runs in a task of its own: keep the Laravel application in it.
        .spawner(tenantry_laravel::spawn)
        // Every new hotel gets its database file, migrated.
        .listener_with({
            let connections = connections.clone();
            move |events| {
                TenantProvisioner::new(connections, events).migrations(tenant_migrations())
            }
        })
        .build();
    let layer = TenancyLayer::new(
        tenancy.clone(),
        SubdomainResolver::new(store, ["localhost"]),
    );

    let app = Application::configure()
        .replace_env(Env::from_iter([("APP_ENV", "local")]))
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
            providers.add(
                TenancyServiceProvider::new(layer, connections.clone())
                    .group(Group::Api)
                    // Registers the `tenantry:migrate` command, for an application whose
                    // binary runs commands (`fn main() -> ExitCode { app::configure().run() }`).
                    .migrations(tenancy.clone(), tenant_migrations()),
            );
        })
        .create();

    // Sign up two hotels, then give them rooms, each in its own database.
    app.scope({
        let (tenancy, connections) = (tenancy.clone(), connections.clone());
        async move || -> Result<(), Box<dyn std::error::Error>> {
            for (id, rooms) in [
                ("acme", "(101, 'single'), (102, 'double')"),
                ("globex", "(1, 'suite')"),
            ] {
                let hotel = Hotel { id: id.parse()? };
                tenancy.create(hotel.clone()).await?;
                let sql = format!("INSERT INTO rooms (number, kind) VALUES {rooms}");
                tenancy
                    .run(
                        hotel,
                        connections.scope(async {
                            db::default_connection()?
                                .query(db::sqlx::AssertSqlSafe(sql))
                                .insert()
                                .await
                        }),
                    )
                    .await??
                    // `laravel::Error` isn't a `std::error::Error`.
                    .map_err(|err| err.to_string())?;
            }
            Ok(())
        }
    })
    .await?;

    app.serve("127.0.0.1:3000").await?;
    Ok(())
}
