//! PostgreSQL Row-Level Security for single-database tenancy.
//!
//! The policy SQL and the audit query live in [`tenantry_postgres::rls`], which explains the
//! model; this module runs the audit with sqlx.

use sqlx::PgPool;
pub use tenantry_postgres::rls::{AUDIT_SQL, TENANT_SETTING, policy_sql};

use crate::error::Result;

/// Lists tables that have a column named `column` but are not fully protected: Row-Level Security
/// not enabled, not forced, or no policy.
///
/// Run it in a test or at startup. An empty list means every table with a tenant column is
/// isolated. `except` lists tables that have the column on purpose and are not tenant data, such
/// as [`PgTenantStore`](crate::PgTenantStore)'s `tenant_domains`, as `schema.table`.
///
/// # Errors
///
/// Database errors.
pub async fn audit(pool: &PgPool, column: &str, except: &[&str]) -> Result<Vec<String>> {
    Ok(sqlx::query_scalar(AUDIT_SQL)
        .bind(column)
        .bind(except)
        .fetch_all(pool)
        .await?)
}
