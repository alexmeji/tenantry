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
//! - [`TenantProvisioner`]: creates and migrates each new tenant's database, schema or file,
//!   with Laravel migrations of its own; [`TenantFleet`] and the `tenantry:migrate` command
//!   bring every tenant up to date.
//!
//! Tenant resolution, authorization, the uniform `404` for unknown and forbidden tenants, events
//! and bootstrappers are tenantry's own; see the [`tenantry`] documentation.
//!
//! ```ignore
//! use laravel::Application;
//! use tenantry::Tenancy;
//! use tenantry::resolve::http::SubdomainResolver;
//! use tenantry_laravel::{TenancyServiceProvider, TenantConnections, TenantProvisioner};
//! use tenantry_tower::TenancyLayer;
//!
//! // The tenants' own migrations, apart from the application's.
//! laravel::db::migrations!(fn tenant_migrations = "database/tenant_migrations");
//!
//! let connections = TenantConnections::postgres_database(&tenants_url, "hotel_")?
//!     .global_max_connections(200)
//!     .build()?;
//! let tenancy = Tenancy::builder(store.clone())
//!     .spawner(tenantry_laravel::spawn)
//!     .listener_with({
//!         let connections = connections.clone();
//!         move |events| TenantProvisioner::new(connections, events).migrations(tenant_migrations())
//!     })
//!     .build();
//! let layer = TenancyLayer::new(tenancy.clone(), SubdomainResolver::new(store, ["example.com"]));
//!
//! Application::configure()
//!     .with_providers(|providers| {
//!         providers.add(
//!             TenancyServiceProvider::new(layer, connections)
//!                 .migrations(tenancy.clone(), tenant_migrations()),
//!         );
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

mod command;
mod connections;
mod layer;
mod provider;
mod provision;

pub use command::MigrateTenants;
pub use connections::{
    CONNECTION_PREFIX, ConnectionGuard, TenantConnections, TenantConnectionsBuilder,
};
pub use layer::{TenantConnectionLayer, TenantConnectionService};
pub use provider::{Group, TenancyServiceProvider};
pub use provision::{MigrationOutcome, TenantFleet, TenantProvisioner};

/// Starts a task with [`laravel::task::spawn`], which keeps the application's context. Pass it
/// to [`TenancyBuilder::spawner`](tenantry::TenancyBuilder::spawner):
///
/// ```ignore
/// let tenancy = Tenancy::builder(store).spawner(tenantry_laravel::spawn).build();
/// ```
///
/// `Tenancy::create` runs the `Created` listeners in a task of their own, so a creation that has
/// started finishes even if the caller is cancelled. Started with plain `tokio::spawn`, that task
/// would lose the Laravel application, and [`TenantProvisioner`] couldn't reach the database
/// manager.
///
/// # Panics
///
/// Outside a Laravel application, like `laravel::task::spawn`.
pub fn spawn(task: futures_util::future::BoxFuture<'static, ()>) -> tokio::task::JoinHandle<()> {
    laravel::task::spawn(task)
}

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
    /// A filesystem error, creating or removing a SQLite database file.
    #[error(transparent)]
    Io(std::io::Error),
    /// The strategy doesn't support this operation.
    #[error("not supported by this strategy: {0}")]
    Unsupported(&'static str),
    /// The tenant's database, schema or file doesn't exist, so it can't be migrated.
    #[error("the storage of tenant `{0}` doesn't exist")]
    StorageMissing(tenantry::TenantId),
    /// An error from Laravel.
    #[error("{0}")]
    Laravel(laravel::Error),
}
