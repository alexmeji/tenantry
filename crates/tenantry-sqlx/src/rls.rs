//! PostgreSQL Row-Level Security for single-database tenancy.
//!
//! The policy SQL and the audit query live in [`tenantry_postgres::rls`], which explains the
//! model; this module runs the audit with sqlx.

use sqlx::PgPool;
pub use tenantry_postgres::rls::{AUDIT_SQL, TENANT_SETTING, policy_sql};

use crate::error::Result;

/// Lists relations that have a column named `column` and can expose more than the current
/// tenant's rows: tables without forced Row-Level Security and the `tenantry_isolation` policy (or
/// with another permissive policy), materialized views and foreign tables, and views without
/// `security_invoker` owned by a role that bypasses RLS. See [`AUDIT_SQL`].
///
/// Views over tenant tables should be created `WITH (security_invoker = true)` (PostgreSQL 15+),
/// so they read as the querying role and its policies apply.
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
