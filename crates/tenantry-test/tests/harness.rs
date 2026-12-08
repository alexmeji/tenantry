//! The harness tests itself: it passes on isolated code and catches leaky code, in all three
//! isolation modes, against a real PostgreSQL server.

#![allow(clippy::unwrap_used, clippy::print_stderr)]

use std::panic::AssertUnwindSafe;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::FutureExt as _;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use sqlx::{AssertSqlSafe, Connection as _, PgConnection, Postgres};
use tenantry::BoxError;
use tenantry_sqlx::{Isolation, RowLevel, SchemaPerTenant, TenantDb, TenantPools, rls};
use tenantry_test::{IsolationHarness, TestTenant};

// ---- setup ---------------------------------------------------------------------------------

fn admin_options() -> Option<PgConnectOptions> {
    if let Ok(url) = std::env::var("TENANTRY_TEST_DATABASE_URL") {
        return Some(url.parse().unwrap());
    }
    assert!(
        std::env::var_os("TENANTRY_REQUIRE_DB").is_none(),
        "TENANTRY_REQUIRE_DB is set but TENANTRY_TEST_DATABASE_URL is not"
    );
    eprintln!("skipping: TENANTRY_TEST_DATABASE_URL is not set");
    None
}

fn unique_prefix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("th{:x}{n}_", (nanos ^ std::process::id()) & 0xff_ffff)
}

async fn pool(options: &PgConnectOptions) -> PgPool {
    PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap()
}

async fn exec(options: &PgConnectOptions, sql: String) {
    let mut conn = PgConnection::connect_with(options).await.unwrap();
    sqlx::raw_sql(AssertSqlSafe(sql))
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();
}

async fn migrator() -> &'static Migrator {
    let dir = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../tenantry-sqlx/tests/migrations"
    );
    Box::leak(Box::new(Migrator::new(Path::new(dir)).await.unwrap()))
}

/// The server state each mode needs, and how to remove it.
struct Scratch {
    admin: PgPool,
    prefix: String,
    /// A database with an unprotected `leak` table, for code that bypasses isolation.
    central: PgPool,
}

impl Scratch {
    async fn new(options: &PgConnectOptions) -> Self {
        let admin = pool(options).await;
        let prefix = unique_prefix();
        let database = format!("{prefix}central");
        sqlx::query(AssertSqlSafe(format!("CREATE DATABASE \"{database}\"")))
            .execute(&admin)
            .await
            .unwrap();
        let central_options = options.clone().database(&database);
        exec(&central_options, "CREATE TABLE leak (n int)".into()).await;
        let central = pool(&central_options).await;
        Self {
            admin,
            prefix,
            central,
        }
    }

    async fn teardown(self) {
        self.central.close().await;
        let names: Vec<String> =
            sqlx::query_scalar("SELECT datname FROM pg_database WHERE starts_with(datname, $1)")
                .bind(&self.prefix)
                .fetch_all(&self.admin)
                .await
                .unwrap();
        for name in names {
            sqlx::query(AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
            )))
            .execute(&self.admin)
            .await
            .unwrap();
        }
        sqlx::query(AssertSqlSafe(format!(
            "DROP ROLE IF EXISTS \"{}app\"",
            self.prefix
        )))
        .execute(&self.admin)
        .await
        .unwrap();
    }
}

// ---- the code under test -------------------------------------------------------------------

async fn add_room() -> Result<(), BoxError> {
    let mut tx = TenantDb::current()?.begin().await?;
    sqlx::query("INSERT INTO rooms (name) VALUES ('101')")
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(())
}

async fn count_rooms() -> Result<i64, BoxError> {
    // Through the bare pool, as an ORM would use it.
    let pool = TenantDb::current()?.pool().await?;
    Ok(sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(&pool)
        .await?)
}

/// Runs `check` and returns its panic message, if it panicked.
async fn panic_message(check: impl Future<Output = ()>) -> Option<String> {
    let panic = AssertUnwindSafe(check).catch_unwind().await.err()?;
    Some(
        panic
            .downcast_ref::<String>()
            .cloned()
            .or_else(|| panic.downcast_ref::<&str>().map(|s| (*s).to_owned()))
            .unwrap_or_default(),
    )
}

/// The same checks for every mode: isolated code passes, leaky code is caught.
async fn exercise(harness: &IsolationHarness<TestTenant, Postgres>, central: &PgPool) {
    harness
        .assert_isolated(|_| add_room(), |_| count_rooms())
        .await;
    harness.assert_fails_without_tenant(count_rooms).await;
    harness
        .assert_no_crosstalk(16, |_| async {
            count_rooms().await?;
            Ok::<_, BoxError>(())
        })
        .await;

    // Code that writes somewhere tenants share is a leak.
    let leak = panic_message(harness.assert_isolated(
        |_| {
            let central = central.clone();
            async move {
                sqlx::query("INSERT INTO leak VALUES (1)")
                    .execute(&central)
                    .await?;
                Ok::<_, BoxError>(())
            }
        },
        |_| {
            let central = central.clone();
            async move {
                Ok::<i64, BoxError>(
                    sqlx::query_scalar("SELECT count(*) FROM leak")
                        .fetch_one(&central)
                        .await?,
                )
            }
        },
    ))
    .await;
    assert!(leak.unwrap().contains("ISOLATION LEAK"));

    // Code that works without a tenant reached data without one.
    let leak = panic_message(harness.assert_fails_without_tenant(|| {
        let central = central.clone();
        async move {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM leak")
                .fetch_one(&central)
                .await
        }
    }))
    .await;
    assert!(leak.unwrap().contains("outside any tenant scope"));

    // A read that doesn't observe the write proves nothing, and the harness says so.
    let useless =
        panic_message(harness.assert_isolated(|_| add_room(), |_| async { Ok::<_, BoxError>(0) }))
            .await;
    assert!(useless.unwrap().contains("proves nothing"));
}

// ---- the three modes -----------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn database_per_tenant() {
    let Some(options) = admin_options() else {
        return;
    };
    let scratch = Scratch::new(&options).await;
    let pools = TenantPools::builder()
        .admin_options(options)
        .database_prefix(&scratch.prefix)
        .build()
        .unwrap();

    let harness = IsolationHarness::builder(pools)
        .migrator(migrator().await)
        .build()
        .await
        .unwrap();
    exercise(&harness, &scratch.central).await;
    harness.cleanup().await.unwrap();
    scratch.teardown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn schema_per_tenant() {
    let Some(options) = admin_options() else {
        return;
    };
    let scratch = Scratch::new(&options).await;
    let schemas = SchemaPerTenant::builder(
        options
            .clone()
            .database(&format!("{}central", scratch.prefix)),
    )
    .max_connections(4)
    .build()
    .await
    .unwrap();

    let harness = IsolationHarness::builder(schemas.clone())
        .tenants(4)
        .migrator(migrator().await)
        .build()
        .await
        .unwrap();
    exercise(&harness, &scratch.central).await;
    harness.cleanup().await.unwrap();
    schemas.pool().close().await;
    scratch.teardown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn row_level() {
    let Some(options) = admin_options() else {
        return;
    };
    let scratch = Scratch::new(&options).await;
    let owner = options
        .clone()
        .database(&format!("{}central", scratch.prefix));
    let role = format!("{}app", scratch.prefix);
    exec(
        &options,
        format!("CREATE ROLE \"{role}\" LOGIN PASSWORD 'app' NOSUPERUSER NOBYPASSRLS"),
    )
    .await;
    exec(
        &owner,
        format!(
            "CREATE TABLE rooms (id bigserial PRIMARY KEY, tenant_id text NOT NULL, name text NOT NULL);
             {policy}
             GRANT SELECT, INSERT ON rooms TO \"{role}\";
             GRANT USAGE ON SEQUENCE rooms_id_seq TO \"{role}\";",
            policy = rls::policy_sql("rooms", "tenant_id", "text").unwrap()
        ),
    )
    .await;
    let row_level = RowLevel::builder(owner.username(&role).password("app"))
        .max_connections(4)
        .build()
        .await
        .unwrap();

    // Tables and policies are set up already: no migrator in row-level mode.
    let harness = IsolationHarness::builder(row_level.clone())
        .build()
        .await
        .unwrap();
    exercise(&harness, &scratch.central).await;
    harness.cleanup().await.unwrap();
    row_level.pool().close().await;
    scratch.teardown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_missing_policy_is_caught() {
    // Row-level mode with a table nobody protected: the harness must report the leak.
    let Some(options) = admin_options() else {
        return;
    };
    let scratch = Scratch::new(&options).await;
    let owner = options
        .clone()
        .database(&format!("{}central", scratch.prefix));
    let role = format!("{}app", scratch.prefix);
    exec(
        &options,
        format!("CREATE ROLE \"{role}\" LOGIN PASSWORD 'app' NOSUPERUSER NOBYPASSRLS"),
    )
    .await;
    exec(
        &owner,
        format!(
            "CREATE TABLE rooms (id bigserial PRIMARY KEY, tenant_id text NOT NULL DEFAULT '', name text NOT NULL);
             GRANT SELECT, INSERT ON rooms TO \"{role}\";
             GRANT USAGE ON SEQUENCE rooms_id_seq TO \"{role}\";"
        ),
    )
    .await;
    let row_level = RowLevel::builder(owner.username(&role).password("app"))
        .build()
        .await
        .unwrap();

    let harness = IsolationHarness::builder(Isolation::from(row_level.clone()))
        .build()
        .await
        .unwrap();
    let leak = panic_message(harness.assert_isolated(|_| add_room(), |_| count_rooms())).await;
    assert!(leak.unwrap().contains("ISOLATION LEAK"));
    harness.cleanup().await.unwrap();
    row_level.pool().close().await;
    scratch.teardown().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_build_removes_what_it_created() {
    let Some(options) = admin_options() else {
        return;
    };
    let scratch = Scratch::new(&options).await;
    let pools = TenantPools::builder()
        .admin_options(options)
        .database_prefix(&scratch.prefix)
        .build()
        .unwrap();
    let broken = concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/../tenantry-sqlx/tests/migrations_broken"
    );
    let broken = Migrator::new(Path::new(broken)).await.unwrap();

    assert!(
        IsolationHarness::builder(pools)
            .migrator(broken)
            .build()
            .await
            .is_err()
    );
    let left: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_database WHERE starts_with(datname, $1) AND datname <> $2",
    )
    .bind(&scratch.prefix)
    .bind(format!("{}central", scratch.prefix))
    .fetch_one(&scratch.admin)
    .await
    .unwrap();
    assert_eq!(left, 0);
    scratch.teardown().await;
}
