//! Multi-tenancy for [Laravel for Rust](https://crates.io/crates/laravel-rust), on [`tenantry`].
//!
//! Each tenant gets its own Laravel database connection, `tenantry:{id}`, registered the first
//! time the tenant is seen and made the default connection for that tenant's requests. Models,
//! `db::query!` and everything else that uses the default connection reach that tenant's data
//! without any change to application code.
//!
//! - [`TenantConnections`]: the per-tenant connections, with the isolation strategy (a database,
//!   a database file, a schema, or Row-Level Security per tenant) and a global connection budget.
//! - [`TenantConnectionLayer`]: makes the tenant's connection the default for each request.
//! - [`TenancyServiceProvider`]: installs [`TenancyLayer`](tenantry_tower::TenancyLayer) and
//!   [`TenantConnectionLayer`] in a middleware group, and checks the setup at boot.
//!
//! Tenant resolution, authorization, the uniform `404` for unknown and forbidden tenants, events
//! and bootstrappers are tenantry's own; see the [`tenantry`] documentation.
//!
//! ```ignore
//! use laravel::Application;
//! use tenantry::Tenancy;
//! use tenantry::resolve::http::SubdomainResolver;
//! use tenantry_laravel::{TenancyServiceProvider, TenantConnections};
//! use tenantry_tower::TenancyLayer;
//!
//! let connections = TenantConnections::postgres_database(&tenants_url, "hotel_")?
//!     .global_max_connections(200)
//!     .build()?;
//! let tenancy = Tenancy::builder(store.clone()).build();
//! let layer = TenancyLayer::new(tenancy, SubdomainResolver::new(store, ["example.com"]));
//!
//! Application::configure()
//!     .with_providers(|providers| {
//!         providers.add(TenancyServiceProvider::new(layer, connections));
//!     })
//!     .create();
//! ```
//!
//! Outside a request (a job, a command, a spawned task), run tenant work with
//! [`Tenancy::run`](tenantry::Tenancy::run) and [`TenantConnections::scope`]:
//!
//! ```ignore
//! tenancy.run(tenant, connections.scope(async { send_invoices().await })).await??;
//! ```
//!
//! # Features
//!
//! `postgres` (default), `mysql` and `sqlite` select the strategies, and enable the matching
//! drivers in `laravel-rust`.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

#[cfg(not(any(feature = "postgres", feature = "mysql", feature = "sqlite")))]
compile_error!(
    "tenantry-laravel needs at least one of the features `postgres`, `mysql` and `sqlite`"
);

mod connections;
mod layer;
mod provider;

pub use connections::{CONNECTION_PREFIX, TenantConnections, TenantConnectionsBuilder};
pub use layer::{TenantConnectionLayer, TenantConnectionService};
pub use provider::{Group, TenancyServiceProvider};

/// What went wrong.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// No tenant scope, or another tenancy error.
    #[error(transparent)]
    Tenancy(#[from] tenantry::TenancyError),
    /// A tenant id, prefix or schema makes an invalid name.
    #[error(transparent)]
    InvalidName(#[from] tenantry::database::InvalidName),
    /// The database URL doesn't parse. The URL isn't repeated: it may hold a password.
    #[error("invalid database URL")]
    InvalidUrl,
    /// `global_max_connections` is smaller than `per_tenant_max_connections`.
    #[error("global_max_connections must be at least per_tenant_max_connections")]
    Budget,
    /// Every tenant connection stayed in use for the whole acquire timeout.
    #[error("tenant connection budget exhausted")]
    Exhausted,
    /// The database role ignores Row-Level Security (a superuser, or `BYPASSRLS`), so the
    /// row-level strategy would isolate nothing.
    #[error(
        "the database role bypasses row-level security (superuser or BYPASSRLS); connect as a \
         role without it"
    )]
    RoleBypassesRls,
    /// An error from Laravel.
    #[error("{0}")]
    Laravel(laravel::Error),
}
