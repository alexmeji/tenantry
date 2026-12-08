//! Tenants with their own database: names and locations.
//!
//! Shared by every database adapter. A tenant's database (or schema, or file) is named
//! `{prefix}{id}` unless the tenant says otherwise, and names are restricted to a character set
//! that is safe as an identifier on PostgreSQL and MySQL and as a file name: they never need
//! escaping beyond quoting, and can't contain path separators.

use crate::{Tenant, TenantId};

/// The longest name allowed: PostgreSQL's identifier limit (`NAMEDATALEN - 1`), which also fits
/// MySQL's (64) and file names.
pub const MAX_IDENTIFIER_LEN: usize = 63;

/// A name that isn't safe as a database, schema or file name for tenantry's purposes.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid name: {reason}")]
pub struct InvalidName {
    /// Why the name was rejected. Never contains the name itself.
    pub reason: &'static str,
}

impl InvalidName {
    /// An `InvalidName` with `reason`, for adapters that add their own checks.
    #[must_use]
    pub const fn new(reason: &'static str) -> Self {
        Self { reason }
    }
}

/// A tenant with its own database, schema or database file.
///
/// The default names it `{prefix}{id}`, with the prefix set on the adapter.
///
/// ```
/// use tenantry::{Tenant, TenantId};
/// use tenantry::database::TenantWithDatabase;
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

/// Where a tenant's data lives: the name of its database (database per tenant), schema (schema
/// per tenant) or database file.
///
/// A closed set of options: tenant data can't inject arbitrary connection settings, such as a
/// host, a user or a password, into the connection config.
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

/// Validates a name given in configuration, such as a template database or an extra schema in
/// the search path: `[a-z0-9_][a-z0-9_-]*`, at most 63 bytes. Unlike [`object_name`], system
/// names like `public` are allowed.
///
/// # Errors
///
/// [`InvalidName`] otherwise.
pub fn validate_name(name: &str) -> Result<(), InvalidName> {
    let ok = !name.is_empty()
        && !name.starts_with('-')
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-');
    if !ok {
        return Err(InvalidName::new(
            "explicit names must match [a-z0-9_][a-z0-9_-]*",
        ));
    }
    if name.len() > MAX_IDENTIFIER_LEN {
        return Err(InvalidName::new(
            "longer than 63 bytes; use a shorter prefix or tenant id",
        ));
    }
    Ok(())
}

/// Names a tenant's database or schema must never take: system databases and schemas of
/// PostgreSQL and MySQL. Provisioning a tenant there, or dropping it, would hit shared state.
const RESERVED: &[&str] = &[
    "public",
    "information_schema",
    "postgres",
    "template0",
    "template1",
    "mysql",
    "sys",
    "performance_schema",
    // Where connections without a tenant point: a tenant here would be every tenantless
    // connection's.
    "tenantry_no_tenant",
];

/// PostgreSQL reserves schema names starting with `pg_` for itself.
const RESERVED_PREFIXES: &[&str] = &["pg_"];

/// The database or schema name of a tenant: `{prefix}{id}`, or the explicit name.
///
/// # Errors
///
/// [`InvalidName`] for a bad explicit name, a name longer than 63 bytes, or a reserved name: a
/// system database or schema (`public`, `mysql`, `postgres`, …), one starting with `pg_`, or
/// `tenantry_no_tenant`.
pub fn object_name(
    prefix: &str,
    id: &TenantId,
    location: &DatabaseLocation,
) -> Result<String, InvalidName> {
    let name = match location {
        DatabaseLocation::Default => format!("{prefix}{id}"),
        DatabaseLocation::Named(name) => name.clone(),
    };
    validate_name(&name)?;
    if RESERVED.contains(&name.as_str()) || RESERVED_PREFIXES.iter().any(|p| name.starts_with(p)) {
        return Err(InvalidName::new(
            "reserved: a system database or schema, a pg_ name, or tenantry_no_tenant",
        ));
    }
    Ok(name)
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
        // Reserved names, however they come about.
        let no_tenant: TenantId = "no_tenant".parse().unwrap();
        assert!(object_name("tenantry_", &no_tenant, &DatabaseLocation::Default).is_err());
        for reserved in ["public", "mysql", "postgres", "template1", "pg_catalog"] {
            let as_id: TenantId = reserved.parse().unwrap();
            assert!(
                object_name("", &as_id, &DatabaseLocation::Default).is_err(),
                "{reserved}"
            );
            assert!(
                object_name("t_", &id, &DatabaseLocation::Named(reserved.into())).is_err(),
                "{reserved}"
            );
        }
        // Configuration names may be system ones.
        assert!(validate_name("public").is_ok());
        assert!(validate_name("template1").is_ok());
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
}
