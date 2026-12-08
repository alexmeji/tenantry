//! Multi-tenant databases for [`tenantry`], on [sqlx](https://docs.rs/sqlx): PostgreSQL, MySQL
//! and SQLite.
//!
//! Three ways to keep tenants apart, chosen with an `Isolation`:
//!
//! | Strategy | PostgreSQL | MySQL | SQLite |
//! |---|---|---|---|
//! | **Database per tenant** (`TenantPools`): one pool per tenant database, under a global connection budget with LRU eviction | yes | yes | yes, a file per tenant |
//! | **Schema per tenant** (`SchemaPerTenant`): one server, one schema per tenant, selected on every connection | yes (`search_path`) | yes (`USE`) | — |
//! | **Single database** (`RowLevel`): shared tables with a tenant column, enforced by the database | yes (Row-Level Security) | — | — |
//!
//! Row-level isolation needs the database to enforce it. MySQL and SQLite can't, and a filter
//! that every query must remember is not something this crate will call isolation.
//!
//! Application code is the same for every strategy: `TenantDb::current()` gives the current
//! tenant's database, and every connection it hands out can only see that tenant's data. Outside
//! a tenant scope it fails; it never falls back to some default database.
//!
//! `SqlxBootstrapper` wires it into a [`Tenancy`](tenantry::Tenancy) (automatic mode), and
//! `Provisioner` creates and migrates the storage of new tenants.
//!
//! # One module per engine
//!
//! Each engine has a module with the same names: [`postgres`], [`mysql`] and [`sqlite`] (behind
//! the features of the same names). The PostgreSQL names are also at the crate root, so
//! `tenantry_sqlx::TenantDb` is `tenantry_sqlx::postgres::TenantDb`. They are aliases of the
//! generic types in [`generic`], the way sqlx's `PgPool` is `Pool<Postgres>`.
//!
//! See `docs/design.md` in the repository for the design and the threat model.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod backend;
mod db;
mod error;
mod fleet;
#[cfg(all(feature = "store", feature = "postgres"))]
pub mod invalidation;
pub mod metrics;
mod pools;
mod provision;
#[cfg(feature = "postgres")]
pub mod rls;
mod shared;
#[cfg(all(
    feature = "store",
    any(feature = "postgres", feature = "mysql", feature = "sqlite")
))]
mod store;

pub use backend::Backend;
pub use error::{Error, Result};
pub use fleet::MigrateFleet;
pub use pools::{BudgetReport, PoolStats};
pub use provision::MigratorRef;
pub use shared::{RowLevelMarker, SchemaMarker};
#[cfg(all(feature = "store", feature = "mysql"))]
pub use store::{MYSQL_SETUP_SQL, MySqlTenantStore};
#[cfg(all(feature = "store", feature = "postgres"))]
pub use store::{PgTenantStore, SETUP_SQL};
#[cfg(all(feature = "store", feature = "sqlite"))]
pub use store::{SQLITE_SETUP_SQL, SqliteTenantStore};
pub use tenantry::database::{DatabaseLocation, InvalidName, TenantWithDatabase};

/// The engine-independent types. Use them through the per-engine aliases ([`postgres`],
/// [`mysql`], [`sqlite`]), or in code that is itself generic over [`Backend`].
pub mod generic {
    pub use crate::backend::{Backend, Options};
    pub use crate::db::{
        Isolation, SqlxBootstrapper, TenantConnection, TenantDb, TenantTransaction,
    };
    pub use crate::pools::{PoolLease, TenantPools, TenantPoolsBuilder};
    pub use crate::provision::Provisioner;
    pub use crate::shared::{RowLevel, SchemaPerTenant, SharedPoolBuilder};
}

/// Declares one engine's aliases.
#[allow(unused_macros)] // with no engine feature enabled
macro_rules! engine_aliases {
    ($db:ty, $name:literal) => {
        #[doc = concat!("The current tenant's ", $name, " database. See [`generic::TenantDb`](crate::generic::TenantDb).")]
        pub type TenantDb = crate::generic::TenantDb<$db>;
        #[doc = concat!("How tenants' data is kept apart on ", $name, ". See [`generic::Isolation`](crate::generic::Isolation).")]
        pub type Isolation = crate::generic::Isolation<$db>;
        #[doc = concat!("One pool per tenant database on ", $name, ". See [`generic::TenantPools`](crate::generic::TenantPools).")]
        pub type TenantPools = crate::generic::TenantPools<$db>;
        #[doc = "Configures [`TenantPools`]."]
        pub type TenantPoolsBuilder = crate::generic::TenantPoolsBuilder<$db>;
        #[doc = "A lease on a tenant's pool."]
        pub type PoolLease = crate::generic::PoolLease<$db>;
        #[doc = "A connection from [`TenantDb::acquire`](crate::generic::TenantDb::acquire)."]
        pub type TenantConnection = crate::generic::TenantConnection<$db>;
        #[doc = "A transaction from [`TenantDb::begin`](crate::generic::TenantDb::begin)."]
        pub type TenantTransaction = crate::generic::TenantTransaction<$db>;
        #[doc = "Puts a [`TenantDb`] in every tenant context."]
        pub type SqlxBootstrapper<T> = crate::generic::SqlxBootstrapper<T, $db>;
        #[doc = "Creates and migrates the storage of new tenants."]
        pub type Provisioner<S> = crate::generic::Provisioner<S, $db>;
    };
}

/// PostgreSQL: database per tenant, schema per tenant, and row-level (Row-Level Security).
#[cfg(feature = "postgres")]
pub mod postgres {
    engine_aliases!(sqlx::Postgres, "PostgreSQL");
    /// Schema per tenant on PostgreSQL (`search_path`).
    pub type SchemaPerTenant = crate::generic::SchemaPerTenant<sqlx::Postgres>;
    /// Row-level isolation on PostgreSQL (Row-Level Security).
    pub type RowLevel = crate::generic::RowLevel<sqlx::Postgres>;
    /// Configures a [`SchemaPerTenant`] or a [`RowLevel`].
    pub type SharedPoolBuilder<M> = crate::generic::SharedPoolBuilder<sqlx::Postgres, M>;
    pub use sqlx::Postgres;
}

/// MySQL: database per tenant, and schema per tenant (`USE`). No row-level mode: MySQL has no
/// row-level security.
#[cfg(feature = "mysql")]
pub mod mysql {
    engine_aliases!(sqlx::MySql, "MySQL");
    /// Schema per tenant on MySQL, where a schema is a database, selected with `USE`.
    pub type SchemaPerTenant = crate::generic::SchemaPerTenant<sqlx::MySql>;
    /// Configures a [`SchemaPerTenant`].
    pub type SharedPoolBuilder<M> = crate::generic::SharedPoolBuilder<sqlx::MySql, M>;
    pub use sqlx::MySql;
}

/// SQLite: a database file per tenant, in one directory.
#[cfg(feature = "sqlite")]
pub mod sqlite {
    engine_aliases!(sqlx::Sqlite, "SQLite");
    pub use crate::backend::sqlite::attach_is_disabled;
    pub use sqlx::Sqlite;
}

#[cfg(feature = "postgres")]
pub use postgres::{
    Isolation, PoolLease, Postgres, Provisioner, RowLevel, SchemaPerTenant, SharedPoolBuilder,
    SqlxBootstrapper, TenantConnection, TenantDb, TenantPools, TenantPoolsBuilder,
    TenantTransaction,
};
