//! Provisioning: [`TenantProvisioner`] gives new tenants their storage, and [`TenantFleet`]
//! migrates every tenant.

use std::fmt;
use std::sync::Arc;

use futures_util::TryStreamExt as _;
use futures_util::future::BoxFuture;
use laravel::db::Migrations;
use tenantry::{
    BoxError, Events, Listener, Tenancy, TenancyEvent, Tenant as _, TenantId, TenantStore,
};

use crate::{Error, TenantConnections};

/// A listener that gives every new tenant its storage: when
/// [`Tenancy::create`](tenantry::Tenancy::create) returns `Ok`, the tenant's database, schema or
/// database file exists and is migrated.
///
/// On `Created` it creates the storage ([`TenantConnections::create_storage`]), dispatches
/// `DatabaseCreated`, runs the tenant migrations ([`TenantConnections::migrate`]) and dispatches
/// `Migrated`. If any step fails, it drops what it created and returns the error, so `create`
/// removes the tenant record again: there are no half-created tenants.
///
/// On `Initializing` it refuses a tenant scope started inside another tenant's connection scope,
/// like [`TenantConnections::guard`].
///
/// On `Deleted` it closes the tenant's connection. With
/// [`drop_storage_on_delete`](Self::drop_storage_on_delete) it also drops the storage on
/// `Deleting`; if that fails, the deletion stops and the tenant record stays.
///
/// Tenants must be created and deleted inside the Laravel application (a request, a command, a
/// job, or `Application::scope`), where the database manager is.
///
/// ```ignore
/// laravel::db::migrations!(fn tenant_migrations = "database/tenant_migrations");
///
/// let tenancy = Tenancy::builder(store)
///     .listener_with(|events| {
///         TenantProvisioner::new(connections.clone(), events).migrations(tenant_migrations())
///     })
///     .build();
/// ```
pub struct TenantProvisioner<S> {
    connections: TenantConnections,
    migrations: Option<Migrations>,
    events: Events<S>,
    drop_storage_on_delete: bool,
}

impl<S> fmt::Debug for TenantProvisioner<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantProvisioner")
            .field("connections", &self.connections)
            .field("migrations", &self.migrations.is_some())
            .field("drop_storage_on_delete", &self.drop_storage_on_delete)
            .finish_non_exhaustive()
    }
}

impl<S: TenantStore> TenantProvisioner<S> {
    /// A provisioner that creates storage, with no migrations.
    #[must_use]
    pub const fn new(connections: TenantConnections, events: Events<S>) -> Self {
        Self {
            connections,
            migrations: None,
            events,
            drop_storage_on_delete: false,
        }
    }

    /// The migrations every new tenant runs: usually
    /// `laravel::db::migrations!(fn tenant_migrations = "database/tenant_migrations")`, a
    /// directory apart from the application's own migrations.
    #[must_use]
    pub fn migrations(mut self, migrations: Migrations) -> Self {
        self.migrations = Some(migrations);
        self
    }

    /// Drops a tenant's database, schema or file, with all its data, when the tenant is
    /// deleted.
    #[must_use]
    pub const fn drop_storage_on_delete(mut self) -> Self {
        self.drop_storage_on_delete = true;
        self
    }

    async fn created(&self, id: &TenantId) -> Result<(), BoxError> {
        if !self.connections.create_storage(id).await? {
            // Row-level: shared tables, nothing of the tenant's own to create or migrate.
            return Ok(());
        }
        let result = self.after_create(id).await;
        if let Err(err) = &result {
            tracing::warn!(tenant = %id, error = %err, "provisioning failed; dropping the tenant's storage");
            if let Err(cleanup) = self.connections.drop_storage(id).await {
                tracing::error!(tenant = %id, error = %cleanup, "could not drop a half-provisioned tenant's storage");
            }
        }
        result
    }

    async fn after_create(&self, id: &TenantId) -> Result<(), BoxError> {
        self.events
            .dispatch(&TenancyEvent::DatabaseCreated { id })
            .await?;
        if let Some(migrations) = &self.migrations {
            let ran = self.connections.migrate(id, migrations).await?;
            let versions = versions(&ran);
            self.events
                .dispatch(&TenancyEvent::Migrated {
                    id,
                    versions: &versions,
                })
                .await?;
        }
        Ok(())
    }
}

impl<S: TenantStore> Listener for TenantProvisioner<S> {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        match *event {
            TenancyEvent::Initializing { .. } => {
                crate::connections::may_initialize(event.tenant_id())?;
                Ok(())
            }
            TenancyEvent::Created { .. } => self.created(event.tenant_id()).await,
            TenancyEvent::Deleting { id } if self.drop_storage_on_delete => {
                Ok(self.connections.drop_storage(id).await?)
            }
            TenancyEvent::Deleted { id } => {
                self.connections.forget(id);
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

/// The versions of migrations named like Laravel's, `2026_10_27_143000_create_rooms_table`: the
/// digits of the leading timestamp, `20261027143000`. Names without one are left out.
fn versions(names: &[String]) -> Vec<i64> {
    names
        .iter()
        .filter_map(|name| {
            let digits: String = name
                .split('_')
                .take_while(|part| !part.is_empty() && part.bytes().all(|b| b.is_ascii_digit()))
                .collect();
            digits.parse().ok()
        })
        .collect()
}

type ListTenants =
    Arc<dyn Fn() -> BoxFuture<'static, Result<Vec<TenantId>, BoxError>> + Send + Sync>;

/// Migrates every tenant, or some of them, with bounded concurrency: what the
/// `tenantry:migrate` command runs, available to application code as a service
/// (`Inject<TenantFleet>`) once [`TenancyServiceProvider::migrations`](crate::TenancyServiceProvider::migrations)
/// is set.
#[derive(Clone)]
pub struct TenantFleet {
    connections: TenantConnections,
    migrations: Migrations,
    list: ListTenants,
}

impl fmt::Debug for TenantFleet {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantFleet")
            .field("connections", &self.connections)
            .finish_non_exhaustive()
    }
}

/// How migrating one tenant went.
#[derive(Debug)]
#[non_exhaustive]
pub enum MigrationOutcome {
    /// The names of the migrations that ran (empty if the tenant was up to date).
    Migrated(Vec<String>),
    /// The tenant's migrations failed; the ones before the failure stay applied.
    Failed(Error),
    /// Not started, because an earlier tenant failed.
    Skipped,
}

impl TenantFleet {
    /// A fleet of `tenancy`'s tenants.
    #[must_use]
    pub fn new<S: TenantStore>(
        tenancy: Tenancy<S>,
        connections: TenantConnections,
        migrations: Migrations,
    ) -> Self {
        let list: ListTenants = Arc::new(move || {
            let tenancy = tenancy.clone();
            Box::pin(async move {
                let ids = tenancy
                    .store()
                    .all()
                    .map_ok(|tenant| tenant.id().clone())
                    .try_collect::<Vec<_>>()
                    .await?;
                Ok(ids)
            })
        });
        Self {
            connections,
            migrations,
            list,
        }
    }

    /// Runs the pending tenant migrations of `only` these tenants, or of every tenant if
    /// `only` is empty, `concurrency` tenants at a time. Unless `continue_on_error`, no tenant
    /// starts after the first failure.
    ///
    /// Must be called inside a Laravel application.
    ///
    /// # Errors
    ///
    /// If the tenants can't be listed. A tenant's own failure is in its outcome.
    pub async fn migrate(
        &self,
        only: Vec<TenantId>,
        concurrency: usize,
        continue_on_error: bool,
    ) -> Result<Vec<(TenantId, MigrationOutcome)>, BoxError> {
        let all = (self.list)().await?;
        // Only tenants that exist: migrating an id with no tenant (a typo, a half-deleted
        // tenant) would at best fail, and must never create anything.
        let (ids, unknown): (Vec<_>, Vec<_>) = if only.is_empty() {
            (all, Vec::new())
        } else {
            only.into_iter().partition(|id| all.contains(id))
        };
        let failed = std::sync::atomic::AtomicBool::new(false);
        let failed = &failed;
        // `task::map` keeps the application context in every operation, which a spawned task
        // would lose.
        let outcomes = laravel::task::map(ids, concurrency.max(1), async |id| {
            if !continue_on_error && failed.load(std::sync::atomic::Ordering::Relaxed) {
                return Ok::<_, std::convert::Infallible>((id, MigrationOutcome::Skipped));
            }
            let outcome = match self.connections.migrate(&id, &self.migrations).await {
                Ok(ran) => MigrationOutcome::Migrated(ran),
                Err(err) => {
                    failed.store(true, std::sync::atomic::Ordering::Relaxed);
                    MigrationOutcome::Failed(err)
                }
            };
            Ok((id, outcome))
        })
        .await;
        let mut outcomes = match outcomes {
            Ok(outcomes) => outcomes,
            Err(never) => match never {},
        };
        outcomes.extend(unknown.into_iter().map(|id| {
            (
                id,
                MigrationOutcome::Failed(Error::Tenancy(tenantry::TenancyError::NotFound)),
            )
        }));
        Ok(outcomes)
    }
}
