//! The SQL behind each isolation strategy, for driver adapters to execute.
//!
//! Statements with `$n` placeholders take bind parameters. Functions that return a `String` build
//! DDL, which PostgreSQL can't parameterize. They splice in only names that passed
//! [`object_name`](crate::object_name) or [`validate_prefix`](crate::validate_prefix), and quote
//! them with [`quote_ident`].

use crate::name::quote_ident;
use crate::rls::TENANT_SETTING;

/// Sets a configuration parameter: `$1` name, `$2` value, `$3` local to the transaction.
pub const SET_CONFIG: &str = "SELECT set_config($1, $2, $3)";

/// The `search_path` of a schema-mode connection with no tenant. The schema doesn't exist, so an
/// unqualified table name fails instead of resolving somewhere unexpected.
pub const NO_TENANT_SCHEMA: &str = "tenantry_no_tenant";

/// Clears the tenant of a row-level connection. Run whenever a connection goes back to a pool.
pub const RESET_ROW_LEVEL: &str = "SELECT set_config('tenantry.tenant_id', '', false)";

/// Clears the tenant of a schema-mode connection. Run whenever a connection goes back to a pool.
pub const RESET_SCHEMA: &str = "SELECT set_config('search_path', 'tenantry_no_tenant', false)";

/// Clears the tenant of a row-level connection being released, and returns whether it is still
/// inside a transaction (one opened with raw SQL, which the driver doesn't track).
pub const RELEASE_ROW_LEVEL: &str =
    "SELECT now() <> statement_timestamp() FROM set_config('tenantry.tenant_id', '', false)";

/// Clears the tenant of a schema-mode connection being released, and returns whether it is still
/// inside a transaction.
pub const RELEASE_SCHEMA: &str = "SELECT now() <> statement_timestamp() \
     FROM set_config('search_path', 'tenantry_no_tenant', false)";

/// Drops session state a tenant may leave on a shared connection: open and held cursors,
/// `LISTEN`s, temporary tables, sequence state, session settings and roles (back to the values the
/// connection started with), and session advisory locks. Not `DISCARD ALL`, which would also drop
/// the driver's prepared statements.
///
/// `RESET ALL` also resets the connection's no-tenant setting: run the strategy's reset after it.
pub const DISCARD_SESSION_STATE: &str = "CLOSE ALL; UNLISTEN *; DISCARD TEMP; DISCARD SEQUENCES; \
     RESET SESSION AUTHORIZATION; RESET ALL; SELECT pg_advisory_unlock_all()";

/// Whether a database named `$1` exists.
pub const DATABASE_EXISTS: &str = "SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)";

/// Whether a schema named `$1` exists.
pub const SCHEMA_EXISTS: &str = "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)";

/// The name of the connected database.
pub const CURRENT_DATABASE: &str = "SELECT current_database()";

/// Whether the connected role ignores Row-Level Security (superuser or `BYPASSRLS`).
pub const ROLE_BYPASSES_RLS: &str =
    "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user";

/// The server's `max_connections`.
pub const MAX_CONNECTIONS: &str = "SHOW max_connections";

/// Connections reserved for superusers.
pub const SUPERUSER_RESERVED_CONNECTIONS: &str = "SHOW superuser_reserved_connections";

/// The setting and value that put a connection in a tenant, per strategy.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum TenantSetting {
    /// Schema per tenant: `search_path` set to the tenant's schema, then any extra schemas.
    SearchPath(String),
    /// Single database: the tenant id, read by Row-Level Security policies.
    TenantId(String),
}

impl TenantSetting {
    /// The setting for a tenant whose schema is `schema`, followed by `extra` schemas. `schema`
    /// must come from [`object_name`](crate::object_name).
    #[must_use]
    pub fn search_path<S: AsRef<str>>(schema: &str, extra: &[S]) -> Self {
        let path = std::iter::once(schema)
            .chain(extra.iter().map(AsRef::as_ref))
            .map(quote_ident)
            .collect::<Vec<_>>()
            .join(", ");
        Self::SearchPath(path)
    }

    /// The setting for the tenant `id`.
    #[must_use]
    pub fn tenant_id(id: &tenantry::TenantId) -> Self {
        Self::TenantId(id.as_str().to_owned())
    }

    /// The parameter name, for `$1` of [`SET_CONFIG`].
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::SearchPath(_) => "search_path",
            Self::TenantId(_) => TENANT_SETTING,
        }
    }

    /// The value, for `$2` of [`SET_CONFIG`].
    #[must_use]
    pub fn value(&self) -> &str {
        match self {
            Self::SearchPath(v) | Self::TenantId(v) => v,
        }
    }
}

/// `CREATE DATABASE`, optionally from a template.
#[must_use]
pub fn create_database(name: &str, template: Option<&str>) -> String {
    let mut sql = format!("CREATE DATABASE {}", quote_ident(name));
    if let Some(template) = template {
        sql.push_str(" TEMPLATE ");
        sql.push_str(&quote_ident(template));
    }
    sql
}

/// `DROP DATABASE … WITH (FORCE)`, which also ends any remaining sessions.
#[must_use]
pub fn drop_database(name: &str) -> String {
    format!("DROP DATABASE IF EXISTS {} WITH (FORCE)", quote_ident(name))
}

/// `CREATE SCHEMA`.
#[must_use]
pub fn create_schema(name: &str) -> String {
    format!("CREATE SCHEMA {}", quote_ident(name))
}

/// `DROP SCHEMA … CASCADE`.
#[must_use]
pub fn drop_schema(name: &str) -> String {
    format!("DROP SCHEMA IF EXISTS {} CASCADE", quote_ident(name))
}

/// The tables of a central tenant store: `tenants` (id, JSON data) and `tenant_domains`.
/// Idempotent.
pub const STORE_SETUP: &str = "\
CREATE TABLE IF NOT EXISTS tenants (
    id         text PRIMARY KEY,
    data       jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS tenant_domains (
    domain    text PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES tenants (id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS tenant_domains_tenant_id ON tenant_domains (tenant_id);
CREATE TABLE IF NOT EXISTS tenant_retired_ids (
    id         text PRIMARY KEY,
    deleted_at timestamptz NOT NULL DEFAULT now()
);
";

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resets_match_the_constants() {
        assert!(RESET_ROW_LEVEL.contains(TENANT_SETTING));
        assert!(RESET_SCHEMA.contains(NO_TENANT_SCHEMA));
    }

    #[test]
    fn settings() {
        let s = TenantSetting::search_path("tenant_a-1", &["public"]);
        assert_eq!(s.name(), "search_path");
        assert_eq!(s.value(), "\"tenant_a-1\", \"public\"");
        let id: tenantry::TenantId = "a".parse().unwrap_or_else(|_| unreachable!());
        assert_eq!(TenantSetting::tenant_id(&id).name(), TENANT_SETTING);
    }

    #[test]
    fn ddl_quotes_names() {
        assert_eq!(
            create_database("t_a", Some("tpl")),
            "CREATE DATABASE \"t_a\" TEMPLATE \"tpl\""
        );
        assert_eq!(
            drop_schema("a\"b"),
            "DROP SCHEMA IF EXISTS \"a\"\"b\" CASCADE"
        );
    }
}
