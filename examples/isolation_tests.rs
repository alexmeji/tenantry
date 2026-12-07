//! Milestone 5: testing your own code for tenant isolation with `tenantry-test`.
//!
//! The functions under test are ordinary application code: they take the tenant's database from
//! the scope and run SQL. The harness creates three throwaway tenants and proves, against a real
//! PostgreSQL server, that:
//!
//! 1. what one tenant writes, no other tenant reads;
//! 2. without a tenant, the code fails instead of reaching a default database;
//! 3. hundreds of interleaved tasks of different tenants never share a connection's tenant.
//!
//! In an application these checks go in `#[tokio::test]` functions; this example runs them once
//! per isolation mode and prints what passed. It also shows the harness catching a leak, with code
//! that writes to a table every tenant shares.
//!
//! Needs PostgreSQL (`docker compose up -d --wait` in the repository root), then:
//!
//! ```text
//! cargo run -p tenantry-examples --bin isolation_tests
//! ```

// Printing is the point of an example; the workspace lint targets library code.
#![allow(clippy::print_stdout)]

use std::panic::AssertUnwindSafe;
use std::path::Path;

use futures_util::FutureExt as _;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Executor as _};
use tenantry::BoxError;
use tenantry_sqlx::{Isolation, SchemaPerTenant, TenantDb, TenantPools};
use tenantry_test::IsolationHarness;

const PREFIX: &str = "tenantry_iso_";

// ---- application code under test ----

async fn add_room(name: &str) -> Result<(), BoxError> {
    let mut tx = TenantDb::current()?.begin().await?;
    sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
        .bind(name)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn count_rooms() -> Result<i64, BoxError> {
    let mut conn = TenantDb::current()?.acquire().await?;
    Ok(sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(&mut *conn)
        .await?)
}

// ---- the isolation checks ----

async fn check(isolation: Isolation, migrator: &'static Migrator) -> Result<(), BoxError> {
    let mode = isolation.name();
    let harness = IsolationHarness::builder(isolation)
        .tenants(3)
        .migrator(migrator)
        .build()
        .await?;

    harness
        .assert_isolated(|_| add_room("Ocean View"), |_| count_rooms())
        .await;
    println!("  ok  {mode}: writes stay with their tenant");

    harness.assert_fails_without_tenant(count_rooms).await;
    println!("  ok  {mode}: no tenant, no data");

    harness
        .assert_no_crosstalk(100, |_| async {
            count_rooms().await?;
            Ok::<_, BoxError>(())
        })
        .await;
    println!("  ok  {mode}: 300 concurrent tasks, no crosstalk");

    harness.cleanup().await?;
    Ok(())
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
    let migrator: &'static Migrator = Box::leak(Box::new(
        Migrator::new(Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/migrations"
        )))
        .await?,
    ));

    // Database per tenant.
    let pools = TenantPools::builder()
        .admin_options(admin_options.clone())
        .database_prefix(PREFIX)
        .build()?;
    check(pools.into(), migrator).await?;

    // Schema per tenant, in one shared database.
    let shared = format!("{PREFIX}shared");
    admin
        .execute(AssertSqlSafe(format!("CREATE DATABASE {shared}")))
        .await?;
    let shared_options = admin_options.clone().database(&shared);
    let schemas = SchemaPerTenant::builder(shared_options.clone())
        .max_connections(4)
        .build()
        .await?;
    check(schemas.clone().into(), migrator).await?;

    // And a leak, caught: a "tenant" function that writes to a table every tenant shares.
    let central = PgPoolOptions::new()
        .max_connections(2)
        .connect_with(shared_options)
        .await?;
    central
        .execute("CREATE TABLE public.audit_log (entry text)")
        .await?;
    let harness = IsolationHarness::builder(schemas.clone())
        .migrator(migrator)
        .build()
        .await?;
    let caught = AssertUnwindSafe(harness.assert_isolated(
        |_| {
            let central = central.clone();
            async move {
                sqlx::query("INSERT INTO public.audit_log VALUES ('booked')")
                    .execute(&central)
                    .await?;
                Ok::<_, BoxError>(())
            }
        },
        |_| {
            let central = central.clone();
            async move {
                Ok::<i64, BoxError>(
                    sqlx::query_scalar("SELECT count(*) FROM public.audit_log")
                        .fetch_one(&central)
                        .await?,
                )
            }
        },
    ))
    .catch_unwind()
    .await;
    assert!(caught.is_err(), "the harness must catch the shared table");
    println!("  ok  a write to a shared table is reported as a leak (the panic above)");

    harness.cleanup().await?;
    central.close().await;
    schemas.pool().close().await;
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
