//! Where a tenant's data lives, and safe database names.

use tenantry::{Tenant, TenantId};

use crate::error::{Error, Result};

/// PostgreSQL's identifier limit (`NAMEDATALEN - 1`).
const MAX_IDENTIFIER_LEN: usize = 63;

/// A tenant whose data lives in its own PostgreSQL database.
///
/// The default puts every tenant in a database named `{prefix}{id}` (the prefix is set on
/// [`TenantPools`](crate::TenantPools)), on the server the pools connect to.
///
/// ```
/// use tenantry::{Tenant, TenantId};
/// use tenantry_sqlx::TenantWithDatabase;
///
/// struct Hotel { id: TenantId }
/// impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
/// impl TenantWithDatabase for Hotel {}
/// ```
pub trait TenantWithDatabase: Tenant {
    /// Where this tenant's data lives.
    fn database(&self) -> DatabaseLocation {
        DatabaseLocation::Default
    }
}

/// Where a tenant's data lives.
///
/// A closed set of options: tenant data can't inject arbitrary connection settings (Laravel tenancy
/// v3 merged any `tenancy_db_*` attribute into the connection config, and v4 had to restrict it).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum DatabaseLocation {
    /// `{prefix}{tenant id}` on the configured server.
    #[default]
    Default,
    /// A database with an explicit name on the configured server, for tenants whose database
    /// predates the naming scheme. Must match `[a-z0-9_][a-z0-9_-]*`.
    Named(String),
}

/// Validates a database name prefix: `[a-z_][a-z0-9_]*`, at most 32 bytes.
pub(crate) fn validate_prefix(prefix: &str) -> Result<()> {
    let mut bytes = prefix.bytes();
    let first_ok = bytes
        .next()
        .is_none_or(|b| b.is_ascii_lowercase() || b == b'_');
    if !first_ok
        || prefix.len() > 32
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(Error::InvalidDatabaseName(
            "the prefix must match [a-z_][a-z0-9_]* and be at most 32 bytes",
        ));
    }
    Ok(())
}

/// The database name of a tenant.
pub(crate) fn database_name(
    prefix: &str,
    id: &TenantId,
    location: &DatabaseLocation,
) -> Result<String> {
    let name = match location {
        DatabaseLocation::Default => format!("{prefix}{id}"),
        DatabaseLocation::Named(name) => {
            let ok = !name.is_empty()
                && !name.starts_with('-')
                && name.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-'
                });
            if !ok {
                return Err(Error::InvalidDatabaseName(
                    "explicit database names must match [a-z0-9_][a-z0-9_-]*",
                ));
            }
            name.clone()
        }
    };
    if name.len() > MAX_IDENTIFIER_LEN {
        return Err(Error::InvalidDatabaseName(
            "longer than 63 bytes; use a shorter prefix or tenant id",
        ));
    }
    Ok(name)
}

/// Quotes a PostgreSQL identifier.
///
/// `CREATE DATABASE` and `DROP DATABASE` don't accept bind parameters, so database names must be
/// spliced into the SQL. Names are validated first (see [`database_name`]); quoting is the second
/// line of defense. Doubling `"` is PostgreSQL's escaping rule for quoted identifiers.
pub(crate) fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names() {
        let id: TenantId = "acme-1".parse().unwrap();
        assert_eq!(
            database_name("tenant_", &id, &DatabaseLocation::Default).unwrap(),
            "tenant_acme-1"
        );
        assert_eq!(
            database_name("tenant_", &id, &DatabaseLocation::Named("legacy_db".into())).unwrap(),
            "legacy_db"
        );
        assert!(database_name("", &id, &DatabaseLocation::Named("bad\"name".into())).is_err());
        assert!(database_name("", &id, &DatabaseLocation::Named("Upper".into())).is_err());

        let long: TenantId = "a".repeat(63).parse().unwrap();
        assert!(database_name("tenant_", &long, &DatabaseLocation::Default).is_err());
    }

    #[test]
    fn prefixes() {
        assert!(validate_prefix("tenant_").is_ok());
        assert!(validate_prefix("").is_ok());
        assert!(validate_prefix("t1_").is_ok());
        assert!(validate_prefix("1t").is_err());
        assert!(validate_prefix("tenant-").is_err());
        assert!(validate_prefix("Tenant").is_err());
        assert!(validate_prefix(&"a".repeat(33)).is_err());
    }

    #[test]
    fn quoting() {
        assert_eq!(quote_ident("tenant_acme"), "\"tenant_acme\"");
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    }
}
