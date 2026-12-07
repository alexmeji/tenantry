//! PostgreSQL identifiers. Name rules shared by every adapter live in [`tenantry::database`].

pub use tenantry::database::{
    DatabaseLocation, InvalidName, MAX_IDENTIFIER_LEN, TenantWithDatabase, object_name,
    validate_prefix,
};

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
    use super::*;

    #[test]
    fn quoting() {
        assert_eq!(quote_ident("tenant_acme"), "\"tenant_acme\"");
        assert_eq!(quote_ident("a\"b"), "\"a\"\"b\"");
    }
}
