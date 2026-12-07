//! Running sqlx migrations and reporting what was applied.

use std::collections::HashSet;

use sqlx::migrate::Migrator;
use sqlx::{AssertSqlSafe, PgPool};

use crate::error::Result;

/// Runs `migrator` through `pool` and returns the versions it applied.
///
/// The migrations table is resolved through the connections' `search_path`, so in schema mode it
/// lives inside the tenant's schema.
///
/// This takes a pool rather than a connection: `Migrator::run` on `&mut PgConnection` hits a
/// higher-ranked lifetime limitation once the future must be `Send`, and the public workaround is
/// a pool.
pub(crate) async fn run(pool: &PgPool, migrator: &Migrator) -> Result<Vec<i64>> {
    let before = applied(pool, migrator).await?;
    migrator.run(pool).await?;
    Ok(migrator
        .iter()
        .filter(|m| !m.migration_type.is_down_migration() && !before.contains(&m.version))
        .map(|m| m.version)
        .collect())
}

async fn applied(pool: &PgPool, migrator: &Migrator) -> Result<HashSet<i64>> {
    let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
        .bind(migrator.table_name.as_ref())
        .fetch_one(pool)
        .await?;
    if !exists {
        return Ok(HashSet::new());
    }
    // `table_name` comes from the application's migrator configuration, never from tenant data,
    // and may legitimately be schema-qualified or quoted, so it can't be a bind parameter.
    let versions = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
        "SELECT version FROM {} WHERE success",
        migrator.table_name
    )))
    .fetch_all(pool)
    .await?;
    Ok(versions.into_iter().collect())
}
