//! Lifecycle events and listeners.

use crate::bootstrap::BoxFuture;
use crate::context::TenantContext;
use crate::error::BoxError;
use crate::{AnyTenant, TenantId};

/// An event in a tenant's lifecycle.
///
/// Events are dispatched to every registered [`Listener`], in registration order.
///
/// # Error policy
///
/// Some events can stop the operation they belong to ([`is_blocking`](Self::is_blocking)):
/// `Creating`, `Created`, `Initializing` and `Deleting`. The first listener error stops dispatch
/// and fails the operation. `Created` is included because provisioning (creating and migrating the
/// tenant's database) hangs off it: a tenant whose database couldn't be created must not exist.
///
/// For every other event the operation already happened. Listener errors are logged with
/// `tracing::error!`, the remaining listeners still run, and the operation succeeds.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub enum TenancyEvent<'a> {
    /// A tenant is about to be inserted into the store. Can stop the creation.
    Creating {
        /// The new tenant.
        tenant: &'a dyn AnyTenant,
    },
    /// A tenant was inserted into the store. A listener error deletes it again and fails the
    /// creation.
    Created {
        /// The new tenant.
        tenant: &'a dyn AnyTenant,
    },
    /// Tenancy is about to initialize for a tenant. Can stop it (for example, maintenance mode).
    Initializing {
        /// The tenant.
        tenant: &'a dyn AnyTenant,
    },
    /// Tenancy initialized: every bootstrapper ran.
    Initialized {
        /// The new context.
        ctx: &'a TenantContext,
    },
    /// Tenancy is about to end; bootstrappers are about to be reverted.
    Ending {
        /// The context being ended.
        ctx: &'a TenantContext,
        /// Why it ends.
        reason: EndReason,
    },
    /// Tenancy ended.
    Ended {
        /// The tenant's id.
        id: &'a TenantId,
        /// Why it ended.
        reason: EndReason,
    },
    /// An integration created the tenant's database.
    DatabaseCreated {
        /// The tenant's id.
        id: &'a TenantId,
    },
    /// An integration ran migrations on the tenant's database.
    Migrated {
        /// The tenant's id.
        id: &'a TenantId,
        /// The versions applied by this run (empty if the database was up to date).
        versions: &'a [i64],
    },
    /// A tenant is about to be updated in the store. Can stop the update (to validate a change,
    /// for example).
    Updating {
        /// The tenant as stored before the update.
        previous: &'a dyn AnyTenant,
        /// The tenant being stored.
        tenant: &'a dyn AnyTenant,
    },
    /// A tenant was updated in the store.
    Updated {
        /// The tenant as stored before the update.
        previous: &'a dyn AnyTenant,
        /// The tenant now stored.
        tenant: &'a dyn AnyTenant,
    },
    /// A tenant is about to be deleted from the store. Can stop the deletion.
    Deleting {
        /// The tenant's id.
        id: &'a TenantId,
    },
    /// A tenant was deleted from the store.
    Deleted {
        /// The tenant's id.
        id: &'a TenantId,
    },
}

impl TenancyEvent<'_> {
    /// The event's name, for logs and errors.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Creating { .. } => "creating",
            Self::Created { .. } => "created",
            Self::Initializing { .. } => "initializing",
            Self::Initialized { .. } => "initialized",
            Self::Ending { .. } => "ending",
            Self::Ended { .. } => "ended",
            Self::DatabaseCreated { .. } => "database_created",
            Self::Migrated { .. } => "migrated",
            Self::Updating { .. } => "updating",
            Self::Updated { .. } => "updated",
            Self::Deleting { .. } => "deleting",
            Self::Deleted { .. } => "deleted",
        }
    }

    /// Whether a listener error stops the operation (see the type-level docs).
    #[must_use]
    pub fn is_blocking(&self) -> bool {
        matches!(
            self,
            Self::Creating { .. }
                | Self::Created { .. }
                | Self::Initializing { .. }
                | Self::Updating { .. }
                | Self::Deleting { .. }
        )
    }

    /// The id of the tenant the event is about.
    #[must_use]
    pub fn tenant_id(&self) -> &TenantId {
        match self {
            Self::Creating { tenant }
            | Self::Created { tenant }
            | Self::Initializing { tenant }
            | Self::Updating { tenant, .. }
            | Self::Updated { tenant, .. } => tenant.tenant_id(),
            Self::Initialized { ctx } | Self::Ending { ctx, .. } => ctx.id(),
            Self::Ended { id, .. }
            | Self::DatabaseCreated { id }
            | Self::Migrated { id, .. }
            | Self::Deleting { id }
            | Self::Deleted { id } => id,
        }
    }
}

/// Why a tenant scope ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum EndReason {
    /// The scoped future completed.
    Completed,
    /// The scoped future panicked. The panic is resumed after tenancy ends.
    Panicked,
    /// The scoped future was dropped before completing (for example, the client disconnected).
    Cancelled,
}

/// Reacts to [`TenancyEvent`]s.
///
/// ```
/// use tenantry::{BoxError, Listener, TenancyEvent};
///
/// struct AuditLog;
///
/// impl Listener for AuditLog {
///     async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
///         if let TenancyEvent::Created { tenant } = event {
///             tracing::info!(tenant = %tenant.tenant_id(), "tenant created");
///         }
///         Ok(())
///     }
/// }
/// ```
pub trait Listener: Send + Sync + 'static {
    /// Handles one event. See [`TenancyEvent`] for what an error does.
    fn handle(&self, event: &TenancyEvent<'_>)
    -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// Object-safe version of [`Listener`]; see `DynBootstrapper` for why.
pub(crate) trait DynListener: Send + Sync + 'static {
    fn handle<'a>(&'a self, event: &'a TenancyEvent<'a>) -> BoxFuture<'a, Result<(), BoxError>>;
}

impl<L: Listener> DynListener for L {
    fn handle<'a>(&'a self, event: &'a TenancyEvent<'a>) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(Listener::handle(self, event))
    }
}
