//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.

#![cfg(feature = "mysql")]
#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel};
use sqlx::AssertSqlSafe;
use sqlx::mysql::{MySqlConnectOptions, MySqlPool, MySqlPoolOptions};
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::mysql::{Isolation, SchemaPerTenant, SqlxBootstrapper, TenantDb};

fn options() -> Option<MySqlConnectOptions> {
    std::env::var("TENANTRY_TEST_MYSQL_URL")
        .ok()
        .map(|url| url.parse().unwrap())
}

async fn admin(options: &MySqlConnectOptions) -> MySqlPool {
    MySqlPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap()
}

async fn locked<T>(admin: &MySqlPool, f: impl Future<Output = T>) -> T {
    let mut conn = admin.acquire().await.unwrap();
    let _: Option<i64> = sqlx::query_scalar("SELECT GET_LOCK('tenantry_no_tenant_test', 60)")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    let out = f.await;
    let _: Option<i64> = sqlx::query_scalar("SELECT RELEASE_LOCK('tenantry_no_tenant_test')")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    out
}

async fn drop_databases(admin: &MySqlPool, prefix: &str) {
    let names: Vec<String> = sqlx::query_scalar(
        "SELECT CAST(schema_name AS CHAR) FROM information_schema.schemata WHERE schema_name LIKE CONCAT(?, '%')",
    )
    .bind(prefix)
    .fetch_all(admin)
    .await
    .unwrap();
    for name in names {
        sqlx::raw_sql(AssertSqlSafe(format!("DROP DATABASE IF EXISTS `{name}`")))
            .execute(admin)
            .await
            .unwrap();
    }
}

/// Finding: the user-variable check reads `performance_schema.user_variables_by_thread`.
/// `build()` only checks that the query *runs*. When the Performance Schema doesn't instrument
/// the session (`performance_schema=OFF`, the default on small managed instances, or a
/// `setup_actors` row for the application's user), the query runs and always counts 0, so a
/// connection that set user variables is reused: the leak journal 08 closed is silently back.
#[tokio::test(flavor = "multi_thread")]
async fn user_variables_do_not_reach_the_next_tenant_without_instrumentation() {
    let prefix = common::unique_prefix();
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    // A user of our own whose sessions the Performance Schema doesn't instrument. Only this user
    // is affected; the row is removed at the end.
    let user = format!("{prefix}app");
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE USER '{user}'@'%' IDENTIFIED BY 'app'; GRANT ALL ON *.* TO '{user}'@'%'; \
         INSERT INTO performance_schema.setup_actors (HOST, USER, ROLE, ENABLED, HISTORY) \
         VALUES ('%', '{user}', '%', 'NO', 'NO');"
    )))
    .execute(&admin)
    .await
    .unwrap();
    let app = options.clone().username(&user).password("app");

    let built = locked(&admin, async {
        SchemaPerTenant::builder(app)
            .schema_prefix(&prefix)
            .max_connections(1)
            .build()
            .await
    })
    .await;

    let mut seen = None;
    let mut build_error = None;
    match built {
        // Refusing to start would be the secure outcome.
        Err(err) => build_error = Some(err.to_string()),
        Ok(schemas) => {
            let isolation = Isolation::from(schemas.clone());
            for id in ["alpha", "beta"] {
                isolation.provision(&hotel(id)).await.unwrap();
            }
            let tenancy =
                Tenancy::builder(InMemoryStore::with_tenants([hotel("alpha"), hotel("beta")]))
                    .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
                    .build();
            tenancy
                .run(hotel("alpha"), async {
                    let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
                    sqlx::raw_sql("SET @api_key = 'secret-of-alpha'")
                        .execute(&mut *conn)
                        .await
                        .unwrap();
                })
                .await
                .unwrap();
            seen = tenancy
                .run(hotel("beta"), async {
                    let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
                    sqlx::query_scalar::<_, Option<String>>("SELECT @api_key")
                        .fetch_one(&mut *conn)
                        .await
                        .unwrap()
                })
                .await
                .unwrap();
            drop(tenancy);
            schemas.pool().close().await;
        }
    }

    sqlx::raw_sql(AssertSqlSafe(format!(
        "DELETE FROM performance_schema.setup_actors WHERE USER = '{user}'; DROP USER '{user}'@'%'"
    )))
    .execute(&admin)
    .await
    .unwrap();
    drop_databases(&admin, &prefix).await;

    eprintln!("build error = {build_error:?}, beta saw @api_key = {seen:?}");
    assert_eq!(seen, None, "beta read a variable alpha set");
}

/// Finding: session system variables aren't reset either. `SET autocommit = 0` by one tenant
/// makes the next tenant's writes on that connection vanish (the release hook's `ROLLBACK`).
#[tokio::test(flavor = "multi_thread")]
async fn session_settings_do_not_reach_the_next_tenant() {
    let prefix = common::unique_prefix();
    let Some(options) = options() else { return };
    let admin = admin(&options).await;
    let schemas = locked(&admin, async {
        SchemaPerTenant::builder(options)
            .schema_prefix(&prefix)
            .max_connections(1)
            .build()
            .await
            .unwrap()
    })
    .await;
    let isolation = Isolation::from(schemas.clone());
    for id in ["alpha", "beta"] {
        isolation.provision(&hotel(id)).await.unwrap();
    }
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE TABLE `{prefix}beta`.notes (body TEXT)"
    )))
    .execute(&admin)
    .await
    .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants([hotel("alpha"), hotel("beta")]))
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(isolation.clone()))
        .build();

    tenancy
        .run(hotel("alpha"), async {
            let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
            sqlx::raw_sql("SET autocommit = 0, sql_mode = ''")
                .execute(&mut *conn)
                .await
                .unwrap();
        })
        .await
        .unwrap();
    let autocommit: i64 = tenancy
        .run(hotel("beta"), async {
            let mut conn = TenantDb::current().unwrap().acquire().await.unwrap();
            sqlx::query("INSERT INTO notes (body) VALUES ('kept?')")
                .execute(&mut *conn)
                .await
                .unwrap();
            sqlx::query_scalar("SELECT CAST(@@autocommit AS SIGNED)")
                .fetch_one(&mut *conn)
                .await
                .unwrap()
        })
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(300)).await;
    let kept: i64 = sqlx::query_scalar(AssertSqlSafe(format!(
        "SELECT COUNT(*) FROM `{prefix}beta`.notes"
    )))
    .fetch_one(&admin)
    .await
    .unwrap();

    drop(tenancy);
    schemas.pool().close().await;
    drop_databases(&admin, &prefix).await;
    eprintln!("beta's session autocommit = {autocommit}, rows kept = {kept}");
    assert_eq!(kept, 1, "beta's committed-looking insert was rolled back");
}
