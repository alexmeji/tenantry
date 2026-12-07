//! PostgreSQL multi-tenancy for [`tenantry`], on [sqlx](https://docs.rs/sqlx).
//!
//! Three ways to keep tenants apart, the same three as Laravel tenancy, chosen with [`Isolation`]:
//!
//! - **Database per tenant** ([`TenantPools`]): strongest isolation. One connection pool per
//!   tenant database, under a global connection budget with LRU eviction.
//! - **Schema per tenant** ([`SchemaPerTenant`]): one database, one schema per tenant, selected
//!   through the connection's `search_path`.
//! - **Single database** ([`RowLevel`]): shared tables with a tenant column, enforced by
//!   PostgreSQL Row-Level Security rather than by remembering `WHERE tenant_id = …`.
//!
//! Application code is the same for all three: [`TenantDb::current`] gives the current tenant's
//! database, and every connection it hands out can only see that tenant's data. Outside a tenant
//! scope it fails; it never falls back to some default database.
//!
//! [`SqlxBootstrapper`] wires it into a [`Tenancy`](tenantry::Tenancy) (automatic mode), and
//! [`Provisioner`] creates and migrates the storage of new tenants. [`PgTenantStore`] keeps the
//! tenants themselves in the central database.
//!
//! See `docs/design.md` in the repository for the design and the threat model.

#![forbid(unsafe_code)]

mod db;
mod error;
mod fleet;
mod migrate;
mod pools;
mod provision;
pub mod rls;
mod shared;
#[cfg(feature = "store")]
mod store;

pub use db::{Isolation, SqlxBootstrapper, TenantConnection, TenantDb, TenantTransaction};
pub use error::{Error, Result};
pub use fleet::MigrateFleet;
pub use pools::{BudgetReport, PoolLease, PoolStats, TenantPools, TenantPoolsBuilder};
pub use provision::{MigratorRef, Provisioner};
pub use shared::{RowLevel, RowLevelMarker, SchemaMarker, SchemaPerTenant, SharedPoolBuilder};
#[cfg(feature = "store")]
pub use store::{PgTenantStore, SETUP_SQL};
pub use tenantry_postgres::{DatabaseLocation, InvalidName, TenantWithDatabase};
