//! The README's quickstart, kept here so CI compiles it. Keep the two in sync.
//!
//! ```text
//! docker compose up -d --wait
//! cargo run -p tenantry-examples --bin quickstart
//! curl -H 'Host: acme.localhost' localhost:3000/rooms
//! ```

#![allow(clippy::print_stdout)]

use axum::Router;
use axum::routing::get;
use serde::{Deserialize, Serialize};
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{BoxError, Tenancy, Tenant, TenantId, TenantStore as _};
use tenantry_axum::{CurrentTenant, Db};
use tenantry_sqlx::{
    PgTenantStore, Provisioner, SqlxBootstrapper, TenantPools, TenantWithDatabase,
};
use tenantry_tower::TenancyLayer;

// 1. Your tenant: any struct with an id.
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

impl TenantWithDatabase for Hotel {} // one database per hotel

// 2. Your handlers: the tenant and its database come from the request.
async fn rooms(hotel: CurrentTenant<Hotel>, Db(db): Db) -> Result<String, String> {
    let mut conn = db.acquire().await.map_err(|e| e.to_string())?; // this hotel's database only
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| e.to_string())?;
    Ok(format!("{} has {count} rooms\n", hotel.name))
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let url = "postgres://postgres:postgres@localhost:55432/postgres";

    // 3. Where tenants are stored, and how their databases are managed.
    let store = PgTenantStore::<Hotel>::new(sqlx::PgPool::connect(url).await?);
    store.setup().await?;
    let pools = TenantPools::builder()
        .admin_url(url)
        .database_prefix("quickstart_")
        .build()?;

    // 4. Tenancy: open the tenant's database per request, create and migrate it per new tenant.
    let tenancy = Tenancy::builder(store.clone())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools.clone()))
        .listener_with(|events| {
            Provisioner::new(pools, events).migrator(sqlx::migrate!("./migrations"))
        })
        .build();

    if tenancy.store().find(&"acme".parse()?).await?.is_none() {
        tenancy
            .create(Hotel {
                id: "acme".parse()?,
                name: "Acme Resort".into(),
            })
            .await?; // the database exists and is migrated when this returns
    }

    // 5. The app: `acme.localhost` is Acme's; unknown hosts get a 404.
    let app = Router::new()
        .route("/rooms", get(rooms))
        .layer(TenancyLayer::new(
            tenancy.clone(),
            SubdomainResolver::new(store, ["localhost"]),
        ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    println!("try: curl -H 'Host: acme.localhost' localhost:3000/rooms");
    axum::serve(listener, app).await?;
    Ok(())
}
