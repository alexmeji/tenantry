//! PostgreSQL Row-Level Security for single-database tenancy.
//!
//! In single-database mode every tenant's rows share the same tables, told apart by a tenant
//! column. Filtering by hand (`WHERE tenant_id = $1`) works until someone forgets it once. Here
//! PostgreSQL enforces the filter instead: each tenant connection carries the tenant id in the
//! `tenantry.tenant_id` setting, and a policy on every tenant table only lets rows with that id
//! through.
//!
//! - Reads see only the current tenant's rows.
//! - Writes of rows for another tenant are rejected (`WITH CHECK`).
//! - Inserts fill the tenant column automatically (a column default).
//! - Without a tenant the setting is empty, so queries see no rows and inserts fail: fail-closed.
//!
//! # Requirements
//!
//! Policies don't apply to superusers or roles with `BYPASSRLS`, and by default not to the table
//! owner either. [`policy_sql`] adds `FORCE ROW LEVEL SECURITY` so they apply to the owner too, and
//! [`RowLevel`](crate::RowLevel) refuses to start when the application connects as a role that
//! bypasses RLS. In practice: run migrations as one role, connect the application as another.

use sqlx::PgPool;

use crate::error::{Error, Result};

/// The PostgreSQL setting that holds the current tenant id on tenant connections.
pub const TENANT_SETTING: &str = "tenantry.tenant_id";

/// Column types accepted for the tenant column.
const COLUMN_TYPES: &[&str] = &["text", "varchar", "uuid", "bigint", "integer"];

/// The SQL that puts `table` under tenant isolation, keyed on `column` of type `column_type`.
///
/// Put the output in a migration, after creating the table. It:
///
/// 1. makes `column` default to the current tenant (inserts don't need to set it);
/// 2. enables and forces Row-Level Security;
/// 3. creates the `tenantry_isolation` policy for reads and writes.
///
/// ```
/// let sql = tenantry_sqlx::rls::policy_sql("bookings", "tenant_id", "text")?;
/// assert!(sql.contains("FORCE ROW LEVEL SECURITY"));
/// # Ok::<(), tenantry_sqlx::Error>(())
/// ```
///
/// # Errors
///
/// [`Error::Config`] if a name is not a plain identifier (`[a-z_][a-z0-9_]*`, optionally
/// schema-qualified for the table) or the type isn't one of `text`, `varchar`, `uuid`, `bigint`,
/// `integer`.
pub fn policy_sql(table: &str, column: &str, column_type: &str) -> Result<String> {
    if !table.split('.').all(is_plain_identifier) || table.split('.').count() > 2 {
        return Err(Error::Config(
            "table must be a plain identifier, optionally schema-qualified",
        ));
    }
    if !is_plain_identifier(column) {
        return Err(Error::Config("column must be a plain identifier"));
    }
    if !COLUMN_TYPES.contains(&column_type) {
        return Err(Error::Config("unsupported tenant column type"));
    }
    let current = format!("NULLIF(current_setting('{TENANT_SETTING}', true), '')::{column_type}");
    Ok(format!(
        "ALTER TABLE {table} ALTER COLUMN {column} SET DEFAULT {current};\n\
         ALTER TABLE {table} ENABLE ROW LEVEL SECURITY;\n\
         ALTER TABLE {table} FORCE ROW LEVEL SECURITY;\n\
         CREATE POLICY tenantry_isolation ON {table} USING ({column} = {current}) WITH CHECK ({column} = {current});\n"
    ))
}

fn is_plain_identifier(s: &str) -> bool {
    let mut bytes = s.bytes();
    bytes
        .next()
        .is_some_and(|b| b.is_ascii_lowercase() || b == b'_')
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
        && s.len() <= 63
}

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
    let unprotected = sqlx::query_scalar(
        "SELECT format('%I.%I', n.nspname, c.relname)
         FROM pg_attribute a
         JOIN pg_class c ON c.oid = a.attrelid
         JOIN pg_namespace n ON n.oid = c.relnamespace
         WHERE a.attname = $1 AND NOT a.attisdropped AND c.relkind IN ('r', 'p')
           AND n.nspname NOT IN ('pg_catalog', 'information_schema')
           AND (NOT c.relrowsecurity OR NOT c.relforcerowsecurity
                OR NOT EXISTS (SELECT 1 FROM pg_policy p WHERE p.polrelid = c.oid))
         ORDER BY 1",
    )
    .bind(column)
    .fetch_all(pool)
    .await?;
    Ok(unprotected
        .into_iter()
        .filter(|table: &String| !except.contains(&table.as_str()))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn policy_sql_validates_input() {
        assert!(policy_sql("bookings", "tenant_id", "text").is_ok());
        assert!(policy_sql("app.bookings", "tenant_id", "uuid").is_ok());
        assert!(policy_sql("bookings; drop table x", "tenant_id", "text").is_err());
        assert!(policy_sql("a.b.c", "tenant_id", "text").is_err());
        assert!(policy_sql("bookings", "Tenant", "text").is_err());
        assert!(policy_sql("bookings", "tenant_id", "text); drop").is_err());
    }
}
