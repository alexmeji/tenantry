//! Milestone 4: fleet operations, migrating every tenant and running code for every tenant.
//!
//! Creates five hotels, each with its own database, then:
//!
//! 1. migrates the whole fleet with bounded concurrency, under a connection budget smaller than
//!    the fleet (pools are evicted and rebuilt as the run moves through it);
//! 2. runs application code for every tenant, inside each tenant's scope;
//! 3. runs again for two named tenants only, plus one that doesn't exist.
//!
//! Each step prints its report. Everything the example creates is removed at the end.
//!
//! Needs PostgreSQL (`docker compose up -d --wait` in the repository root), then:
//!
//! ```text
//! cargo run -p tenantry-examples --bin fleet
//! ```

// Printing is the point of an example; the workspace lint targets library code.
#![allow(clippy::print_stdout)]

use std::path::Path;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Executor as _};
use tenantry::fleet::FleetReport;
use tenantry::{BoxError, InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_sqlx::{
    MigrateFleet as _, SqlxBootstrapper, TenantDb, TenantPools, TenantWithDatabase,
};

const PREFIX: &str = "tenantry_fleet_";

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

fn print<R: std::fmt::Debug>(title: &str, report: &FleetReport<R>) {
    println!("== {title} ({:.0?})", report.elapsed);
    for (id, value) in report.succeeded() {
        println!("  ok      {id:10} {value:?}");
    }
    for (id, error) in report.failed() {
        println!("  failed  {id:10} {error}");
    }
    for id in report.skipped() {
        println!("  skipped {id}");
    }
    println!();
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let admin_url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@localhost:55432/postgres".into());
    let admin_options: PgConnectOptions = admin_url.parse()?;
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(admin_options.clone())
        .await?;
    cleanup(&admin).await?;

    // A budget for two pools at a time, smaller than the fleet on purpose.
    let pools = TenantPools::builder()
        .admin_options(admin_options)
        .database_prefix(PREFIX)
        .global_max_connections(4)
        .per_tenant_max_connections(2)
        .build()?;

    let hotels: Vec<Hotel> = ["acme", "globex", "initech", "umbrella", "wonka"]
        .into_iter()
        .map(|id| Hotel {
            id: id.parse().unwrap_or_else(|_| unreachable!()),
        })
        .collect();
    for hotel in &hotels {
        pools.create_database(hotel).await?;
    }
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants(hotels))
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools.clone()))
        .build();

    // Migrate every tenant.
    let migrator = Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/migrations"
    )))
    .await?;
    let report = tenancy
        .for_each_tenant()
        .concurrency(4)
        .migrate(pools.clone(), Arc::new(migrator))
        .await?;
    print("migrate: versions applied", &report);
    assert!(report.is_success());

    // Run any code for every tenant, inside each tenant's scope.
    let report = tenancy
        .for_each_tenant()
        .concurrency(4)
        .run(|ctx| async move {
            let db = TenantDb::current()?;
            let mut tx = db.begin().await?;
            sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
                .bind(format!("{} suite", ctx.id()))
                .execute(&mut *tx)
                .await?;
            let rooms: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok(rooms)
        })
        .await;
    print("run: rooms per tenant", &report);
    assert!(report.is_success());

    // --tenants=acme,wonka,ghost
    let report = tenancy
        .for_each_tenant()
        .only(["acme".parse()?, "wonka".parse()?, "ghost".parse()?])
        .continue_on_error()
        .run(|_| async {
            let db = TenantDb::current()?;
            let mut conn = db.acquire().await?;
            let name: String = sqlx::query_scalar("SELECT current_database()")
                .fetch_one(&mut *conn)
                .await?;
            Ok(name)
        })
        .await;
    print("run --tenants=acme,wonka,ghost: database used", &report);
    assert_eq!(report.failed().count(), 1);

    let stats = pools.stats();
    println!(
        "pools: {} built, {} evicted, budget {}/{} in use",
        stats.pool_builds, stats.evictions, stats.reserved, stats.budget
    );

    drop((tenancy, pools));
    cleanup(&admin).await?;
    Ok(())
}

async fn cleanup(admin: &PgPool) -> Result<(), BoxError> {
    let databases: Vec<String> =
        sqlx::query_scalar("SELECT datname FROM pg_database WHERE starts_with(datname, $1)")
            .bind(PREFIX)
            .fetch_all(admin)
            .await?;
    for database in databases {
        admin
            .execute(AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS \"{database}\" WITH (FORCE)"
            )))
            .await?;
    }
    Ok(())
}
