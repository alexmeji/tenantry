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
//! the `RowLevel` pool of `tenantry-sqlx` refuses to start when the application connects as a role that
//! bypasses RLS. In practice: run migrations as one role, connect the application as another.

use crate::name::InvalidName;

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
/// let sql = tenantry_postgres::rls::policy_sql("bookings", "tenant_id", "text")?;
/// assert!(sql.contains("FORCE ROW LEVEL SECURITY"));
/// # Ok::<(), tenantry_postgres::InvalidName>(())
/// ```
///
/// # Errors
///
/// [`InvalidName`] if a name is not a plain identifier (`[a-z_][a-z0-9_]*`, optionally
/// schema-qualified for the table) or the type isn't one of `text`, `varchar`, `uuid`, `bigint`,
/// `integer`.
pub fn policy_sql(table: &str, column: &str, column_type: &str) -> Result<String, InvalidName> {
    if table.split('.').count() > 2 || !table.split('.').all(is_plain_identifier) {
        return Err(InvalidName::new(
            "table must be a plain identifier, optionally schema-qualified",
        ));
    }
    if !is_plain_identifier(column) {
        return Err(InvalidName::new("column must be a plain identifier"));
    }
    if !COLUMN_TYPES.contains(&column_type) {
        return Err(InvalidName::new("unsupported tenant column type"));
    }
    let setting = format!("NULLIF(current_setting('{TENANT_SETTING}', true), '')");
    let default = format!("{setting}::{column_type}");
    // The policy's tenant, in a subquery so PostgreSQL computes it once per query rather than
    // once per row. It is NULL (no rows, no writes) unless the setting is the canonical text of
    // its value: otherwise ids `7`, `07` and `007` would all be tenant 7 in a `bigint` column,
    // and a uuid id with or without hyphens the same tenant. (A column default can't hold a
    // subquery; a non-canonical id there still fails the policy's `WITH CHECK`.)
    let current = format!(
        "(SELECT v FROM (SELECT {setting}::{column_type} AS v, {setting} AS s) t \
         WHERE v::text = s)"
    );
    Ok(format!(
        "ALTER TABLE {table} ALTER COLUMN {column} SET DEFAULT {default};\n\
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

/// Lists relations (as `schema.name`) that have a column named `$1` and can expose more than the
/// current tenant's rows:
///
/// - tables without Row-Level Security enabled and forced, or without the `tenantry_isolation`
///   policy, or with another *permissive* policy (permissive policies combine with `OR`, so a
///   `USING (true)` beside ours opens the table);
/// - materialized views and foreign tables, which Row-Level Security can't protect;
/// - views without `security_invoker` owned by a role that bypasses Row-Level Security (a
///   superuser or `BYPASSRLS`): they read the table as their owner, so every tenant's rows.
///
/// Relations listed in `$2` (a `text[]` of `schema.name`) are skipped: ones that have the column
/// on purpose but are not tenant data, such as a central store's `tenant_domains`.
///
/// Run it in a test or at startup. No rows means every relation with a tenant column is isolated.
pub const AUDIT_SQL: &str = "\
SELECT format('%I.%I', n.nspname, c.relname)
FROM pg_attribute a
JOIN pg_class c ON c.oid = a.attrelid
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE a.attname = $1 AND NOT a.attisdropped
  AND n.nspname NOT IN ('pg_catalog', 'information_schema')
  AND (
    (c.relkind IN ('r', 'p') AND (
        NOT c.relrowsecurity OR NOT c.relforcerowsecurity
        OR NOT EXISTS (SELECT 1 FROM pg_policy p
                       WHERE p.polrelid = c.oid AND p.polname = 'tenantry_isolation')
        OR EXISTS (SELECT 1 FROM pg_policy p
                   WHERE p.polrelid = c.oid AND p.polname <> 'tenantry_isolation'
                     AND p.polpermissive)))
    OR c.relkind IN ('m', 'f')
    OR (c.relkind = 'v'
        AND NOT EXISTS (SELECT 1 FROM unnest(c.reloptions) o
                        WHERE lower(o) IN ('security_invoker=true', 'security_invoker=on',
                                           'security_invoker=1', 'security_invoker=yes'))
        AND EXISTS (SELECT 1 FROM pg_roles r
                    WHERE r.oid = c.relowner AND (r.rolsuper OR r.rolbypassrls))))
  AND format('%I.%I', n.nspname, c.relname) <> ALL ($2::text[])
ORDER BY 1";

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
