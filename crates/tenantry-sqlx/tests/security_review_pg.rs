//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.

#![cfg(feature = "postgres")]
#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel};
use sqlx::Connection as _;
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::{RowLevel, SqlxBootstrapper, TenantDb, rls};

/// Finding: the release hook drops temporary tables and advisory locks, but a `WITH HOLD` cursor
/// (materialized with the declaring tenant's rows) and session settings stay on the connection.
#[tokio::test(flavor = "multi_thread")]
async fn held_cursors_and_session_settings_do_not_outlive_the_tenant() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let admin = common::admin_pool(&options).await;
    let prefix = common::unique_prefix();
    let database = format!("{prefix}rls");
    let role = format!("{prefix}app");
    let owner = common::scratch_database(&admin, &options, &database).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE \"{role}\" LOGIN PASSWORD 'app' NOSUPERUSER NOBYPASSRLS"
    )))
    .execute(&admin)
    .await
    .unwrap();
    let setup = format!(
        "CREATE TABLE rooms (id bigserial PRIMARY KEY, tenant_id text NOT NULL, name text NOT NULL);
         {policy}
         INSERT INTO rooms (tenant_id, name) VALUES ('alpha', 'alpha-secret'), ('beta', 'beta-room');
         GRANT SELECT, INSERT, UPDATE, DELETE ON rooms TO \"{role}\";
         GRANT USAGE ON SEQUENCE rooms_id_seq TO \"{role}\";",
        policy = rls::policy_sql("rooms", "tenant_id", "text").unwrap(),
    );
    let mut conn = sqlx::PgConnection::connect_with(&owner).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(setup))
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    let row_level = RowLevel::builder(owner.clone().username(&role).password("app"))
        .max_connections(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(row_level.clone()))
        .build();

    tenancy
        .run(hotel("alpha"), async {
            let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
            // A paginated export that keeps a cursor between requests.
            sqlx::raw_sql(
                "DECLARE export CURSOR WITH HOLD FOR SELECT name FROM rooms; \
                 SET statement_timeout = '1ms'",
            )
            .execute(&mut *conn)
            .await
            .unwrap();
        })
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;

    let (leaked, timeout) = tenancy
        .run(hotel("beta"), async {
            let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
            let timeout: String = sqlx::query_scalar("SELECT current_setting('statement_timeout')")
                .fetch_one(&mut *conn)
                .await
                .unwrap_or_else(|err| format!("query failed: {err}"));
            let leaked: Result<Vec<String>, _> = sqlx::query_scalar("FETCH ALL FROM export")
                .fetch_all(&mut *conn)
                .await;
            (leaked.map_err(|err| err.to_string()), timeout)
        })
        .await
        .unwrap();

    drop(tenancy);
    row_level.pool().close().await;
    common::drop_databases(&admin, &database).await;
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP ROLE IF EXISTS \"{role}\""
    )))
    .execute(&admin)
    .await
    .unwrap();

    eprintln!("beta fetched from alpha's cursor: {leaked:?}; beta's statement_timeout: {timeout}");
    assert!(
        !matches!(&leaked, Ok(rows) if rows.iter().any(|r| r == "alpha-secret")),
        "beta read alpha's rows through a held cursor: {leaked:?}"
    );
    assert_eq!(timeout, "0", "alpha's session setting reached beta");
}
