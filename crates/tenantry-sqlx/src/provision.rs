//! [`Provisioner`]: creates and migrates a tenant's storage when the tenant is created.

use std::fmt;
use std::sync::Arc;

use sqlx::migrate::Migrator;
use tenantry::{BoxError, Events, Listener, TenancyEvent, Tenant, TenantStore};

use crate::db::Isolation;
use crate::error::Error;
use tenantry::database::TenantWithDatabase;

use crate::backend::Backend;

/// A listener that gives every new tenant its storage (creates and migrates its database or
/// schema), synchronously: when [`Tenancy::create`](tenantry::Tenancy::create)
/// returns `Ok`, the tenant is ready to use.
///
/// On `Created` it provisions (database or schema), dispatches `DatabaseCreated`, runs the
/// migrations and dispatches `Migrated`. If any step fails, it removes what it created and
/// returns the error, so `create` deletes the tenant record again: no half-created tenants.
///
/// With [`deprovision_on_delete`](Self::deprovision_on_delete) it also removes the storage on
/// `Deleting`; if that fails, the deletion is stopped and the tenant record stays.
///
/// ```no_run
/// # use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
/// # use tenantry_sqlx::{Provisioner, SqlxBootstrapper, TenantPools, TenantWithDatabase};
/// # #[derive(Clone)] struct Hotel { id: TenantId }
/// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
/// # impl TenantWithDatabase for Hotel {}
/// # fn example(pools: TenantPools, store: InMemoryStore<Hotel>, migrator: &'static sqlx::migrate::Migrator) {
/// // `migrator` is usually `static MIGRATOR: Migrator = sqlx::migrate!("./tenant_migrations");`
/// let tenancy = Tenancy::builder(store)
///     .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools.clone()))
///     .listener_with(move |events| Provisioner::new(pools, events).migrator(migrator))
///     .build();
/// # }
/// ```
pub struct Provisioner<S, DB: Backend> {
    isolation: Isolation<DB>,
    migrator: Option<MigratorRef>,
    events: Events<S>,
    deprovision_on_delete: bool,
}

/// A migrator held by a [`Provisioner`]: built from a `&'static Migrator`, a `Migrator` or an
/// `Arc<Migrator>`.
#[derive(Clone)]
pub struct MigratorRef(Source);

#[derive(Clone)]
enum Source {
    Static(&'static Migrator),
    Shared(Arc<Migrator>),
}

impl MigratorRef {
    /// The migrator.
    #[must_use]
    pub fn get(&self) -> &Migrator {
        match &self.0 {
            Source::Static(m) => m,
            Source::Shared(m) => m,
        }
    }
}

impl fmt::Debug for MigratorRef {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("MigratorRef")
            .field(&self.get().iter().count())
            .finish()
    }
}

impl From<&'static Migrator> for MigratorRef {
    fn from(m: &'static Migrator) -> Self {
        Self(Source::Static(m))
    }
}

impl From<Arc<Migrator>> for MigratorRef {
    fn from(m: Arc<Migrator>) -> Self {
        Self(Source::Shared(m))
    }
}

impl From<Migrator> for MigratorRef {
    fn from(m: Migrator) -> Self {
        Self(Source::Shared(Arc::new(m)))
    }
}

impl<S, DB: Backend> Provisioner<S, DB>
where
    S: TenantStore,
    S::Tenant: TenantWithDatabase,
{
    /// A provisioner for `isolation`. Build it inside
    /// [`TenancyBuilder::listener_with`](tenantry::TenancyBuilder::listener_with), which provides
    /// `events`.
    pub fn new(isolation: impl Into<Isolation<DB>>, events: Events<S>) -> Self {
        Self {
            isolation: isolation.into(),
            migrator: None,
            events,
            deprovision_on_delete: false,
        }
    }

    /// Migrations to run on every new tenant: a `&'static Migrator` (from `sqlx::migrate!`), a
    /// `Migrator` or an `Arc<Migrator>`. Ignored in row-level mode, where tenants share the schema.
    #[must_use]
    pub fn migrator(mut self, migrator: impl Into<MigratorRef>) -> Self {
        self.migrator = Some(migrator.into());
        self
    }

    /// Also drop the tenant's database or schema when the tenant is deleted. **Destroys data.**
    #[must_use]
    pub fn deprovision_on_delete(mut self) -> Self {
        self.deprovision_on_delete = true;
        self
    }

    async fn created(&self, tenant: &S::Tenant) -> Result<(), BoxError> {
        self.isolation.provision(tenant).await?;
        let result = self.after_provision(tenant).await;
        if let Err(err) = &result {
            tracing::warn!(tenant = %tenant.id(), error = %err, "provisioning failed; removing the tenant's storage");
            if let Err(cleanup) = self.isolation.deprovision(tenant).await {
                tracing::error!(tenant = %tenant.id(), error = %cleanup, "could not remove a half-provisioned tenant's storage");
            }
        }
        result
    }

    async fn after_provision(&self, tenant: &S::Tenant) -> Result<(), BoxError> {
        let id = tenant.id();
        if !matches!(self.isolation, Isolation::RowLevel(_)) {
            self.events
                .dispatch(&TenancyEvent::DatabaseCreated { id })
                .await?;
        }
        if let Some(migrator) = &self.migrator
            && !matches!(self.isolation, Isolation::RowLevel(_))
        {
            let versions = self.isolation.migrate(tenant, migrator.get()).await?;
            self.events
                .dispatch(&TenancyEvent::Migrated {
                    id,
                    versions: &versions,
                })
                .await?;
        }
        Ok(())
    }

    async fn deleting(&self, id: &tenantry::TenantId) -> Result<(), BoxError> {
        let Some(tenancy) = self.events.tenancy() else {
            return Ok(());
        };
        let Some(tenant) = tenancy.store().find(id).await? else {
            return Ok(());
        };
        self.isolation.deprovision(&tenant).await?;
        Ok(())
    }
}

impl<S, DB: Backend> Listener for Provisioner<S, DB>
where
    S: TenantStore,
    S::Tenant: TenantWithDatabase,
{
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        match *event {
            TenancyEvent::Created { tenant } => {
                let Some(tenant) = tenant.downcast_ref::<S::Tenant>() else {
                    return Err(Error::Config("Created event for a tenant of another type").into());
                };
                self.created(tenant).await
            }
            TenancyEvent::Deleting { id } if self.deprovision_on_delete => self.deleting(id).await,
            _ => Ok(()),
        }
    }
}

impl<S, DB: Backend> fmt::Debug for Provisioner<S, DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Provisioner")
            .field("isolation", &self.isolation)
            .field("migrations", &self.migrator.is_some())
            .field("deprovision_on_delete", &self.deprovision_on_delete)
            .finish_non_exhaustive()
    }
}
