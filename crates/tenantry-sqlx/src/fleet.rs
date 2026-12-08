//! Fleet migrations: migrating every tenant's database or schema.

use std::future::Future;
use std::sync::Arc;

use tenantry::database::TenantWithDatabase;
use tenantry::fleet::{FleetReport, ForEachTenant};
use tenantry::{BoxError, TenancyEvent, Tenant, TenantStore};

use crate::backend::Backend;

use crate::db::Isolation;
use crate::error::{Error, Result};
use crate::provision::MigratorRef;

/// Adds [`migrate`](MigrateFleet::migrate) to [`ForEachTenant`].
///
/// ```no_run
/// # use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
/// # use tenantry_sqlx::{Isolation, TenantWithDatabase};
/// # #[derive(Clone)] struct Hotel { id: TenantId }
/// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
/// # impl TenantWithDatabase for Hotel {}
/// # async fn example(
/// #     tenancy: Tenancy<InMemoryStore<Hotel>>,
/// #     isolation: Isolation,
/// #     migrator: &'static sqlx::migrate::Migrator,
/// # ) -> Result<(), tenantry_sqlx::Error> {
/// use tenantry_sqlx::MigrateFleet as _;
///
/// let report = tenancy
///     .for_each_tenant()
///     .concurrency(8)
///     .migrate(isolation, migrator)
///     .await?;
/// for (tenant, versions) in report.succeeded() {
///     println!("{tenant}: applied {versions:?}");
/// }
/// # Ok(()) }
/// ```
pub trait MigrateFleet {
    /// Runs `migrator` on every tenant's database or schema, and dispatches `Migrated` for each
    /// tenant migrated. The report lists the versions applied per tenant.
    ///
    /// Runs without initializing tenancy (see [`ForEachTenant::each`]), so a maintenance-mode
    /// listener doesn't block it. In database-per-tenant mode each tenant takes budget like any
    /// other pool, so a fleet migration can't exceed the connection budget.
    ///
    /// # Errors
    ///
    /// [`Error::Unsupported`] in row-level mode, where all tenants share one schema: migrate it
    /// once, with sqlx directly. Per-tenant failures are in the report, not in the error.
    fn migrate<DB: Backend>(
        self,
        isolation: impl Into<Isolation<DB>>,
        migrator: impl Into<MigratorRef>,
    ) -> impl Future<Output = Result<FleetReport<Vec<i64>>>> + Send;
}

impl<S> MigrateFleet for ForEachTenant<S>
where
    S: TenantStore,
    S::Tenant: TenantWithDatabase,
{
    fn migrate<DB: Backend>(
        self,
        isolation: impl Into<Isolation<DB>>,
        migrator: impl Into<MigratorRef>,
    ) -> impl Future<Output = Result<FleetReport<Vec<i64>>>> + Send {
        let isolation = isolation.into();
        let migrator = migrator.into();
        async move {
            if matches!(isolation, Isolation::RowLevel(_)) {
                return Err(Error::Unsupported("row-level"));
            }
            let tenancy = self.tenancy().clone();
            let shared = Arc::new((isolation, migrator, tenancy));
            Ok(self
                .each(move |tenant: S::Tenant| {
                    let shared = Arc::clone(&shared);
                    async move {
                        let (isolation, migrator, tenancy) = &*shared;
                        let versions = isolation.migrate(&tenant, migrator.get()).await?;
                        let id = tenant.id();
                        tenancy
                            .dispatch(&TenancyEvent::Migrated {
                                id,
                                versions: &versions,
                            })
                            .await?;
                        Ok::<_, BoxError>(versions)
                    }
                })
                .await)
        }
    }
}
