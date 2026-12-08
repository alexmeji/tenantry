//! [`TenancyServiceProvider`]: installs tenancy in a Laravel application.

use std::fmt;

use http::request::Parts;
use laravel::config::Config;
use laravel::container::{Container, Registrar};
use laravel::foundation::ServiceProvider;
use laravel::http::layer;
use tenantry::TenantStore;
use tenantry::resolve::TenantResolver;
use tenantry_tower::TenancyLayer;

use laravel::db::Migrations;
use tenantry::Tenancy;

use crate::{MigrateTenants, TenantConnectionLayer, TenantConnections, TenantFleet};

/// Which middleware group gets tenancy.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Group {
    /// The `web` group (routes in `src/routes/web.rs`).
    Web,
    /// The `api` group (routes in `src/routes/api.rs`).
    Api,
    /// Both groups.
    Both,
}

/// A Laravel service provider that runs every route of a middleware group as its tenant, with
/// the tenant's connection as the default connection.
///
/// It appends [`TenancyLayer`] and then [`TenantConnectionLayer`] to the group, after the
/// framework's own middleware, so sessions and CSRF use the application's connection and the
/// handler uses the tenant's.
///
/// At boot it:
///
/// - refuses a row-level database role that bypasses Row-Level Security
///   ([`TenantConnections::verify_role`]);
/// - warns about a default cache store, queue connection or feature store that is
///   database-backed and names no connection. Inside a tenant request it uses the tenant's
///   connection: a job dispatched there is written to the tenant's database, where no worker
///   looks for it. That keeps tenants apart, but it is rarely what you want; give the store an
///   explicit connection (the application's central one) unless it is.
///
/// ```ignore
/// .with_providers(|providers| {
///     providers.add(TenancyServiceProvider::new(layer, connections));
/// })
/// ```
pub struct TenancyServiceProvider<S, R> {
    tenancy: TenancyLayer<S, R>,
    connections: TenantConnections,
    group: Group,
    fleet: Option<TenantFleet>,
}

impl<S, R> fmt::Debug for TenancyServiceProvider<S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyServiceProvider")
            .field("connections", &self.connections)
            .field("group", &self.group)
            .finish_non_exhaustive()
    }
}

impl<S, R> TenancyServiceProvider<S, R>
where
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
{
    /// A provider for the `web` group.
    #[must_use]
    pub const fn new(tenancy: TenancyLayer<S, R>, connections: TenantConnections) -> Self {
        Self {
            tenancy,
            connections,
            group: Group::Web,
            fleet: None,
        }
    }

    /// The tenant migrations: registers [`TenantFleet`] as a service and the `tenantry:migrate`
    /// command, which runs them on every tenant (`tenantry:migrate --help`).
    #[must_use]
    pub fn migrations(mut self, tenancy: Tenancy<S>, migrations: Migrations) -> Self {
        self.fleet = Some(TenantFleet::new(
            tenancy,
            self.connections.clone(),
            migrations,
        ));
        self
    }

    /// The middleware group that gets tenancy (default [`Group::Web`]).
    #[must_use]
    pub const fn group(mut self, group: Group) -> Self {
        self.group = group;
        self
    }
}

impl<S, R> ServiceProvider for TenancyServiceProvider<S, R>
where
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
{
    fn register(&self, app: &mut Registrar) {
        if let Some(fleet) = &self.fleet {
            app.instance(fleet.clone());
            app.commands().add::<MigrateTenants>();
        }
        let tenancy = layer(self.tenancy.clone());
        let connections = layer(TenantConnectionLayer::new(self.connections.clone()));
        let middleware = app.middleware();
        if matches!(self.group, Group::Web | Group::Both) {
            let (tenancy, connections) = (tenancy.clone(), connections.clone());
            middleware.web(|web| {
                web.append((tenancy, connections));
            });
        }
        if matches!(self.group, Group::Api | Group::Both) {
            middleware.api(|api| {
                api.append((tenancy, connections));
            });
        }
    }

    async fn boot(&self, _app: &Container) -> laravel::Result<()> {
        for store in default_connection_stores(&laravel::config()) {
            tracing::warn!(
                store,
                "this database-backed store names no connection, so inside a tenant request it \
                 uses the tenant's database; give it the application's connection unless that is \
                 what you want"
            );
        }
        self.connections
            .verify_role()
            .await
            .map_err(|err| laravel::Error::msg(format!("tenantry: {err}")))
    }
}

/// The default stores that are database-backed and name no connection.
fn default_connection_stores(config: &Config) -> Vec<&'static str> {
    use laravel::config::cache::StoreConfig;
    use laravel::config::features::Store;
    use laravel::config::queue::ConnectionConfig;

    let mut found = Vec::new();
    if let Some(StoreConfig::Database(store)) = config.cache.stores.get(&config.cache.default)
        && store.connection.is_none()
    {
        found.push("cache");
    }
    if let Some(ConnectionConfig::Database(queue)) =
        config.queue.connections.get(&config.queue.default)
        && queue.connection.is_none()
    {
        found.push("queue");
    }
    if config.features.store == Store::Database && config.features.connection.is_none() {
        found.push("features");
    }
    found
}
