//! Driver-independent PostgreSQL building blocks for [`tenantry`].
//!
//! Tenant isolation on PostgreSQL comes down to SQL and to which connection runs it:
//!
//! - **database per tenant:** which database the connection opens;
//! - **schema per tenant:** the connection's `search_path`;
//! - **single database:** a session setting read by Row-Level Security policies.
//!
//! This crate holds that SQL, plus the validation and quoting of tenant database and schema
//! names. It depends on no driver. Driver adapters such as `tenantry-sqlx` execute it, so every
//! adapter shares one audited implementation, and isolation never depends on an ORM: anything
//! that talks to PostgreSQL through an isolated connection is isolated.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod name;
pub mod rls;
pub mod sql;

pub use name::{
    DatabaseLocation, InvalidName, MAX_IDENTIFIER_LEN, TenantWithDatabase, object_name,
    quote_ident, validate_prefix,
};
