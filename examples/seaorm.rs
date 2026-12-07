//! SeaORM on top of tenantry, with no ORM-specific integration.
//!
//! tenantry isolates tenants at the connection level, so an ORM needs no plugin: it is handed a
//! pool from `TenantDb::pool()`, and every connection it takes from that pool can only see the
//! current tenant's data. The entity below is plain SeaORM and knows nothing about tenants.
//!
//! The example creates two hotels, adds rooms through SeaORM inside each hotel's scope, reads them
//! back, and checks that neither hotel sees the other's rooms. It fails loudly if they do.
//!
//! Needs PostgreSQL (`docker compose up -d --wait` in the repository root), then:
//!
//! ```text
//! cargo run -p tenantry-examples --bin seaorm -- database
//! cargo run -p tenantry-examples --bin seaorm -- schema
//! cargo run -p tenantry-examples --bin seaorm -- row-level
//! ```
//!
//! `DATABASE_URL` overrides the server (default: the docker compose one). It must be a superuser,
//! because the example creates databases and roles.

// Printing is the point of an example; the workspace lint targets library code.
#![allow(clippy::print_stdout)]

use std::path::Path;

use sea_orm::{ActiveModelTrait, EntityTrait, QueryOrder, Set, SqlxPostgresConnector};
use serde::{Deserialize, Serialize};
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Executor as _};
use tenantry::{BoxError, InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_sqlx::{
    Isolation, Provisioner, RowLevel, SchemaPerTenant, SqlxBootstrapper, TenantDb, TenantPools,
    TenantWithDatabase, rls,
};

const SCRATCH_PREFIX: &str = "tenantry_seaorm_";
const APP_ROLE: &str = "tenantry_seaorm_app";

/// A plain SeaORM entity. No tenant column, no tenant filter.
// SeaORM's derives expect public items.
#[allow(unreachable_pub)]
mod room {
    use sea_orm::entity::prelude::*;

    #[derive(Clone, Debug, PartialEq, Eq, DeriveEntityModel)]
    #[sea_orm(table_name = "rooms")]
    pub struct Model {
        #[sea_orm(primary_key)]
        pub id: i64,
        pub name: String,
    }

    #[derive(Copy, Clone, Debug, EnumIter, DeriveRelation)]
    pub enum Relation {}

    impl ActiveModelBehavior for ActiveModel {}
}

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

/// Application code: get the tenant's pool, hand it to SeaORM, use SeaORM as usual.
async fn add_rooms(names: &[&str]) -> Result<(), BoxError> {
    let db = SqlxPostgresConnector::from_sqlx_postgres_pool(TenantDb::current()?.pool().await?);
    for name in names {
        room::ActiveModel {
            name: Set((*name).to_owned()),
            ..Default::default()
        }
        .insert(&db)
        .await?;
    }
    Ok(())
}

async fn list_rooms() -> Result<Vec<String>, BoxError> {
    let db = SqlxPostgresConnector::from_sqlx_postgres_pool(TenantDb::current()?.pool().await?);
    let rooms = room::Entity::find()
        .order_by_asc(room::Column::Id)
        .all(&db)
        .await?;
    Ok(rooms.into_iter().map(|r| r.name).collect())
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let mode = std::env::args().nth(1).unwrap_or_else(|| "database".into());
    let admin_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:55432/postgres".into());
    let admin_options: PgConnectOptions = admin_url.parse()?;
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(admin_options.clone())
        .await?;
    cleanup(&admin).await?;

    // One scratch database for the shared modes; per-tenant databases in database mode.
    let shared_db = format!("{SCRATCH_PREFIX}shared");
    admin
        .execute(AssertSqlSafe(format!("CREATE DATABASE {shared_db}")))
        .await?;
    let shared_options = admin_options.clone().database(&shared_db);
    let migrator = Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/migrations"
    )))
    .await?;

    let isolation: Isolation = match mode.as_str() {
        "database" => TenantPools::builder()
            .admin_options(admin_options.clone())
            .database_prefix(SCRATCH_PREFIX)
            .build()?
            .into(),
        "schema" => SchemaPerTenant::builder(shared_options.clone())
            .max_connections(2)
            .build()
            .await?
            .into(),
        "row-level" => row_level_setup(&admin, shared_options).await?.into(),
        other => {
            return Err(
                format!("unknown mode `{other}`: use database, schema or row-level").into(),
            );
        }
    };
    println!("== SeaORM on {mode} isolation ==\n");

    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .listener_with(move |events| Provisioner::new(isolation, events).migrator(migrator))
        .build();

    let hotels = [
        ("acme", &["Ocean View 101", "Garden 102"][..]),
        ("globex", &["Penthouse"][..]),
    ];
    for (id, rooms) in hotels {
        let hotel = Hotel { id: id.parse()? };
        tenancy.create(hotel.clone()).await?;
        tenancy.run(hotel, add_rooms(rooms)).await??;
    }
    for (id, expected) in hotels {
        let rooms = tenancy
            .run(Hotel { id: id.parse()? }, list_rooms())
            .await??;
        println!("{id:7} sees {rooms:?}");
        assert_eq!(rooms, expected, "{id} must see exactly its own rooms");
    }

    // Outside any tenant scope there is no pool to hand to the ORM.
    assert!(TenantDb::current().is_err());
    println!("\noutside a tenant: no TenantDb, so no pool for the ORM");

    drop(tenancy);
    cleanup(&admin).await?;
    Ok(())
}

/// Row-level mode: the shared table gets a tenant column and a policy (created by the owner), and
/// the app connects as a role that doesn't bypass RLS. The SeaORM entity doesn't map `tenant_id`:
/// the column default fills it in, and the policy filters on it.
async fn row_level_setup(admin: &PgPool, options: PgConnectOptions) -> Result<RowLevel, BoxError> {
    admin
        .execute(AssertSqlSafe(format!(
            "CREATE ROLE {APP_ROLE} LOGIN PASSWORD 'example' NOSUPERUSER NOBYPASSRLS"
        )))
        .await?;
    let owner = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(options.clone())
        .await?;
    owner
        .execute(AssertSqlSafe(format!(
            "CREATE TABLE rooms (id bigserial PRIMARY KEY, tenant_id text NOT NULL, name text NOT NULL);
             {policy}
             GRANT SELECT, INSERT ON rooms TO {APP_ROLE};
             GRANT USAGE ON SEQUENCE rooms_id_seq TO {APP_ROLE};",
            policy = rls::policy_sql("rooms", "tenant_id", "text")?
        )))
        .await?;
    assert!(rls::audit(&owner, "tenant_id", &[]).await?.is_empty());
    owner.close().await;

    Ok(
        RowLevel::builder(options.username(APP_ROLE).password("example"))
            .max_connections(2)
            .build()
            .await?,
    )
}

/// Removes everything the example creates.
async fn cleanup(admin: &PgPool) -> Result<(), BoxError> {
    let databases: Vec<String> =
        sqlx::query_scalar("SELECT datname FROM pg_database WHERE starts_with(datname, $1)")
            .bind(SCRATCH_PREFIX)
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
