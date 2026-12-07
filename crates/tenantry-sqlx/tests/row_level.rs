//! Single-database tenancy with Row-Level Security against PostgreSQL.

#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel};
use sqlx::postgres::PgConnectOptions;
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::{Error, RowLevel, SqlxBootstrapper, TenantDb, rls};

/// A scratch database with a `rooms` table under RLS, owned by the superuser, and an application
/// role that can use it.
async fn setup() -> Option<(sqlx::PgPool, String, PgConnectOptions, PgConnectOptions)> {
    let options = common::admin_options()?;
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
         CREATE TABLE settings (key text PRIMARY KEY, tenant_id text NOT NULL);
         {policy}
         GRANT SELECT, INSERT, UPDATE, DELETE ON rooms, settings TO \"{role}\";
         GRANT USAGE ON SEQUENCE rooms_id_seq TO \"{role}\";",
        policy = rls::policy_sql("rooms", "tenant_id", "text").unwrap(),
    );
    let mut conn = sqlx::PgConnection::connect_with(&owner).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(setup))
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::Connection::close(conn).await.unwrap();

    let app = owner.clone().username(&role).password("app");
    Some((admin, database, owner, app))
}

async fn teardown(admin: &sqlx::PgPool, database: &str) {
    common::drop_databases(admin, database).await;
    let role = database.trim_end_matches("rls").to_owned() + "app";
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP ROLE IF EXISTS \"{role}\""
    )))
    .execute(admin)
    .await
    .unwrap();
}

use sqlx::Connection as _;

#[tokio::test(flavor = "multi_thread")]
async fn rows_are_isolated_by_the_database_itself() {
    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    // One connection, so every tenant reuses the same one: nothing may carry over.
    let row_level = RowLevel::builder(app)
        .max_connections(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(row_level.clone()))
        .build();

    for id in ["alpha", "beta"] {
        tenancy
            .run(hotel(id), async move {
                let db = TenantDb::current().unwrap();
                let mut conn = db.acquire().await.unwrap();
                // No tenant_id: the column default fills it in.
                sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
                    .bind(format!("{id}-101"))
                    .execute(&mut *conn)
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
    }

    for id in ["alpha", "beta"] {
        let (rooms, foreign_insert) = tenancy
            .run(hotel(id), async {
                let db = TenantDb::current().unwrap();
                let mut tx = db.begin().await.unwrap();
                let rooms: Vec<String> = sqlx::query_scalar("SELECT name FROM rooms")
                    .fetch_all(&mut *tx)
                    .await
                    .unwrap();
                // Writing a row for another tenant is rejected by the policy's WITH CHECK.
                let foreign_insert =
                    sqlx::query("INSERT INTO rooms (tenant_id, name) VALUES ('other', 'x')")
                        .execute(&mut *tx)
                        .await;
                (rooms, foreign_insert)
            })
            .await
            .unwrap();
        assert_eq!(rooms, vec![format!("{id}-101")]);
        let err = foreign_insert.unwrap_err();
        assert!(err.to_string().contains("row-level security"), "{err}");
    }

    // Without a tenant: no rows, and inserts fail.
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(row_level.pool())
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert!(
        sqlx::query("INSERT INTO rooms (name) VALUES ('orphan')")
            .execute(row_level.pool())
            .await
            .is_err()
    );

    drop(tenancy);
    row_level.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roles_that_bypass_rls_are_refused() {
    let Some((admin, database, owner, _app)) = setup().await else {
        return;
    };
    // The test URL's user is a superuser.
    let err = RowLevel::builder(owner.clone()).build().await.unwrap_err();
    assert!(matches!(err, Error::RlsBypass), "{err:?}");

    let tooling = RowLevel::builder(owner)
        .allow_rls_bypass()
        .build()
        .await
        .unwrap();
    tooling.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn audit_finds_tenant_tables_without_a_policy() {
    let Some((admin, database, owner, _app)) = setup().await else {
        return;
    };
    let pool = common::admin_pool(&owner).await;
    // `settings` has a tenant column but no policy.
    assert_eq!(
        rls::audit(&pool, "tenant_id", &[]).await.unwrap(),
        ["public.settings"]
    );
    assert!(
        rls::audit(&pool, "tenant_id", &["public.settings"])
            .await
            .unwrap()
            .is_empty()
    );

    pool.close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn behind_a_transaction_pooler_only_transactions_are_allowed() {
    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    let row_level = RowLevel::builder(app)
        .transaction_pooler()
        .build()
        .await
        .unwrap();
    let db = tenantry_sqlx::Isolation::from(row_level.clone())
        .tenant_db(&hotel("alpha"))
        .unwrap();

    assert!(matches!(
        db.acquire().await,
        Err(Error::TransactionRequired)
    ));

    let mut tx = db.begin().await.unwrap();
    sqlx::query("INSERT INTO rooms (name) VALUES ('101')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // The setting was local to the transaction: nothing is left on the connection.
    let leftover: String = sqlx::query_scalar("SELECT current_setting('tenantry.tenant_id', true)")
        .fetch_one(row_level.pool())
        .await
        .unwrap();
    assert_eq!(leftover, "");

    row_level.pool().close().await;
    teardown(&admin, &database).await;
}
