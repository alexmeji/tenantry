//! Tenant database and schema names.

use tenantry::{Tenant, TenantId};

/// PostgreSQL's identifier limit (`NAMEDATALEN - 1`).
pub const MAX_IDENTIFIER_LEN: usize = 63;

/// A name that isn't a safe PostgreSQL identifier for tenantry's purposes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid name: {reason}")]
pub struct InvalidName {
    /// Why the name was rejected. Never contains the name itself.
    pub reason: &'static str,
}

impl InvalidName {
    pub(crate) const fn new(reason: &'static str) -> Self {
        Self { reason }
    }
}

/// A tenant with its own PostgreSQL database or schema.
///
/// The default names it `{prefix}{id}`, with the prefix set on the adapter.
///
/// ```
/// use tenantry::{Tenant, TenantId};
/// use tenantry_postgres::TenantWithDatabase;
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

/// Where a tenant's data lives: the name of its database (database per tenant) or schema (schema
/// per tenant).
///
/// A closed set of options: tenant data can't inject arbitrary connection settings (Laravel tenancy
/// v3 merged any `tenancy_db_*` attribute into the connection config, and v4 had to restrict it).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum DatabaseLocation {
    /// `{prefix}{tenant id}`.
    #[default]
    Default,
    /// An explicit name, for tenants whose database or schema predates the naming scheme. Must
    /// match `[a-z0-9_][a-z0-9_-]*`.
    Named(String),
}

/// Validates a name prefix: `[a-z_][a-z0-9_]*`, at most 32 bytes (empty is allowed).
///
/// # Errors
///
/// [`InvalidName`] otherwise.
pub fn validate_prefix(prefix: &str) -> Result<(), InvalidName> {
    let first_ok = prefix
        .bytes()
        .next()
        .is_none_or(|b| b.is_ascii_lowercase() || b == b'_');
    if !first_ok
        || prefix.len() > 32
        || !prefix
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_')
    {
        return Err(InvalidName::new(
            "the prefix must match [a-z_][a-z0-9_]* and be at most 32 bytes",
        ));
    }
    Ok(())
}

/// The database or schema name of a tenant: `{prefix}{id}`, or the explicit name.
///
/// # Errors
///
/// [`InvalidName`] for a bad explicit name, or a name longer than 63 bytes.
pub fn object_name(
    prefix: &str,
    id: &TenantId,
    location: &DatabaseLocation,
) -> Result<String, InvalidName> {
    let name = match location {
        DatabaseLocation::Default => format!("{prefix}{id}"),
        DatabaseLocation::Named(name) => {
            let ok = !name.is_empty()
                && !name.starts_with('-')
                && name.bytes().all(|b| {
                    b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-'
                });
            if !ok {
                return Err(InvalidName::new(
                    "explicit names must match [a-z0-9_][a-z0-9_-]*",
                ));
            }
            name.clone()
        }
    };
    if name.len() > MAX_IDENTIFIER_LEN {
        return Err(InvalidName::new(
            "longer than 63 bytes; use a shorter prefix or tenant id",
        ));
    }
    Ok(name)
}

/// Quotes a PostgreSQL identifier.
///
/// `CREATE DATABASE`, `CREATE SCHEMA` and their `DROP`s don't accept bind parameters, so names
/// must be spliced into the SQL. Names are validated first ([`object_name`]); quoting is the
/// second line of defense. Doubling `"` is PostgreSQL's escaping rule for quoted identifiers.
#[must_use]
pub fn quote_ident(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[test]
    fn names() {
        let id: TenantId = "acme-1".parse().unwrap();
        assert_eq!(
            object_name("tenant_", &id, &DatabaseLocation::Default).unwrap(),
            "tenant_acme-1"
        );
        assert_eq!(
            object_name("tenant_", &id, &DatabaseLocation::Named("legacy_db".into())).unwrap(),
            "legacy_db"
        );
        assert!(object_name("", &id, &DatabaseLocation::Named("bad\"name".into())).is_err());
        assert!(object_name("", &id, &DatabaseLocation::Named("Upper".into())).is_err());
        assert!(object_name("", &id, &DatabaseLocation::Named("-x".into())).is_err());

        let long: TenantId = "a".repeat(63).parse().unwrap();
        assert!(object_name("tenant_", &long, &DatabaseLocation::Default).is_err());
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
