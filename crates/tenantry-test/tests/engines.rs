//! The harness on MySQL (database per tenant, schema per tenant) and SQLite (a file per tenant).
//!
//! MySQL needs `TENANTRY_TEST_MYSQL_URL` (see `docker-compose.yml`); without it those tests are
//! skipped, unless `TENANTRY_REQUIRE_DB=1`. SQLite needs nothing.

#![allow(clippy::unwrap_used)]

use std::path::{Path, PathBuf};

use sqlx::migrate::Migrator;
use sqlx::mysql::MySqlConnectOptions;
use tenantry::BoxError;
use tenantry_test::IsolationHarness;

fn migrations(dir: &str) -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../tenantry-sqlx/tests")
        .join(dir)
}

fn mysql_options() -> Option<MySqlConnectOptions> {
    if let Ok(url) = std::env::var("TENANTRY_TEST_MYSQL_URL") {
        return Some(url.parse().unwrap());
    }
    assert!(
        std::env::var_os("TENANTRY_REQUIRE_DB").is_none(),
        "TENANTRY_REQUIRE_DB is set but TENANTRY_TEST_MYSQL_URL is not"
    );
    None
}

mod mysql {
    use tenantry_sqlx::mysql::{SchemaPerTenant, TenantDb, TenantPools};

    use super::*;

    async fn add_room() -> Result<(), BoxError> {
        let mut tx = TenantDb::current()?.begin().await?;
        sqlx::query("INSERT INTO rooms (name) VALUES ('101')")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn count_rooms() -> Result<i64, BoxError> {
        let pool = TenantDb::current()?.pool().await?;
        Ok(sqlx::query_scalar("SELECT COUNT(*) FROM rooms")
            .fetch_one(&pool)
            .await?)
    }

    async fn exercise<T>(harness: &IsolationHarness<T, sqlx::MySql>)
    where
        T: tenantry::Tenant + tenantry_sqlx::TenantWithDatabase + Clone,
    {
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
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn database_per_tenant() {
        let Some(options) = mysql_options() else {
            return;
        };
        let pools = TenantPools::builder()
            .admin_options(options)
            .database_prefix("hm_")
            .per_tenant_max_connections(2)
            .build()
            .unwrap();
        let harness = IsolationHarness::builder(pools)
            .migrator(Migrator::new(migrations("migrations_mysql")).await.unwrap())
            .build()
            .await
            .unwrap();
        exercise(&harness).await;
        harness.cleanup().await.unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn schema_per_tenant() {
        let Some(options) = mysql_options() else {
            return;
        };
        let schemas = SchemaPerTenant::builder(options)
            .schema_prefix("hs_")
            .max_connections(3)
            .build()
            .await
            .unwrap();
        let harness = IsolationHarness::builder(schemas.clone())
            .migrator(Migrator::new(migrations("migrations_mysql")).await.unwrap())
            .build()
            .await
            .unwrap();
        exercise(&harness).await;
        harness.cleanup().await.unwrap();
        schemas.pool().close().await;
    }
}

mod sqlite {
    use tenantry_sqlx::sqlite::{TenantDb, TenantPools};

    use super::*;

    async fn add_room() -> Result<(), BoxError> {
        let mut tx = TenantDb::current()?.begin().await?;
        sqlx::query("INSERT INTO rooms (name) VALUES ('101')")
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    async fn count_rooms() -> Result<i64, BoxError> {
        let pool = TenantDb::current()?.pool().await?;
        Ok(sqlx::query_scalar("SELECT COUNT(*) FROM rooms")
            .fetch_one(&pool)
            .await?)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn file_per_tenant() {
        let dir = std::env::temp_dir().join(format!("tenantry-harness-{}", std::process::id()));
        let pools = TenantPools::builder()
            .directory(&dir)
            .per_tenant_max_connections(2)
            .build()
            .unwrap();
        let harness = IsolationHarness::builder(pools)
            .migrator(
                Migrator::new(migrations("migrations_sqlite"))
                    .await
                    .unwrap(),
            )
            .build()
            .await
            .unwrap();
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
        harness.cleanup().await.unwrap();
        let _ = std::fs::remove_dir_all(dir);
    }
}
