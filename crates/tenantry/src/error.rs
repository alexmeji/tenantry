//! Error types.

use crate::TenantId;

/// A boxed error, used where the library carries errors from user code (bootstrappers,
/// listeners, stores) without knowing their type.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;

/// Errors returned by tenancy operations.
///
/// `NotFound` deliberately carries no identifier: these errors reach HTTP responses, and an
/// unknown tenant should look the same as a forbidden one (see the design document, §5.7).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum TenancyError {
    /// The code ran outside any tenant scope.
    ///
    /// This is the fail-closed path: anything that needs a tenant and doesn't find one returns
    /// this error instead of falling back to shared or central data.
    #[error("no tenant in the current context")]
    NoTenant,

    /// The code ran inside an explicit central scope ([`Tenancy::central`](crate::Tenancy::central)),
    /// where tenant data is unavailable by design.
    #[error("code ran in an explicit central scope")]
    CentralScope,

    /// The tenant does not exist.
    #[error("tenant not found")]
    NotFound,

    /// The tenant in the context is not of the requested type.
    #[error("the current tenant is a `{actual}`, not a `{expected}`")]
    TenantTypeMismatch {
        /// The requested type.
        expected: &'static str,
        /// The type stored in the context.
        actual: &'static str,
    },

    /// No bootstrapper put a resource of the requested type into the context.
    #[error("no `{type_name}` in the tenant context; is its bootstrapper registered?")]
    MissingResource {
        /// The requested type.
        type_name: &'static str,
    },

    /// A bootstrapper failed while initializing tenancy.
    #[error("bootstrapper `{bootstrapper}` failed for tenant `{tenant}`")]
    Bootstrap {
        /// The failing bootstrapper's type name.
        bootstrapper: &'static str,
        /// The tenant being initialized.
        tenant: TenantId,
        /// The bootstrapper's error.
        #[source]
        source: BoxError,
    },

    /// A listener rejected an event that can stop an operation (`Creating`, `Created`,
    /// `Initializing`, `Deleting`).
    #[error("listener rejected the `{event}` event")]
    Listener {
        /// The event's name.
        event: &'static str,
        /// The listener's error.
        #[source]
        source: BoxError,
    },

    /// The tenant store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Errors returned by a [`TenantStore`](crate::TenantStore).
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StoreError {
    /// A tenant with this id already exists.
    #[error("tenant `{0}` already exists")]
    AlreadyExists(TenantId),

    /// The id belonged to a tenant that was deleted, and the store doesn't reuse ids: with
    /// row-level isolation a new tenant under an old id would see the old tenant's rows.
    #[error("tenant id `{0}` belonged to a deleted tenant and can't be reused")]
    Retired(TenantId),

    /// The store doesn't support this operation (such as [`update`](crate::TenantStore::update)
    /// on a store written before it existed).
    #[error("the tenant store doesn't support `{0}`")]
    Unsupported(&'static str),

    /// The store's backend failed (a database error, an unreachable service…).
    #[error("tenant store backend error")]
    Backend(#[source] BoxError),
}

impl StoreError {
    /// Wraps a backend error.
    pub fn backend(err: impl Into<BoxError>) -> Self {
        Self::Backend(err.into())
    }
}
