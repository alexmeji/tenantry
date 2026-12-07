//! The [`Tenant`] trait and its type-erased form, [`AnyTenant`].

use std::any::Any;

use crate::TenantId;

/// A tenant record: your own type, usually a struct loaded from the central database.
///
/// This is the equivalent of the `Tenant` model in Laravel tenancy. The only requirement is that
/// the tenant can report its [`TenantId`]; extra capabilities (such as "this tenant has its own
/// database") are separate traits provided by integrations.
///
/// # Why `Send + Sync + 'static`
///
/// The tenant is shared through the tenant context, which can be read from any task on Tokio's
/// multi-threaded runtime (`Send + Sync`) and can outlive the request that resolved it, for
/// example inside a spawned task (`'static`: it borrows nothing short-lived).
///
/// ```
/// use tenantry::{Tenant, TenantId};
///
/// struct Hotel {
///     id: TenantId,
///     name: String,
/// }
///
/// impl Tenant for Hotel {
///     fn id(&self) -> &TenantId {
///         &self.id
///     }
/// }
/// ```
pub trait Tenant: Send + Sync + 'static {
    /// The tenant's identifier.
    fn id(&self) -> &TenantId;
}

/// A type-erased [`Tenant`].
///
/// Parts of the library that don't know your tenant type (bootstrappers, event listeners) see the
/// tenant as `&dyn AnyTenant`. Use `downcast_ref` (on `dyn AnyTenant`) to get your type
/// back.
///
/// It is implemented for every `T: Tenant`; you never implement it yourself.
pub trait AnyTenant: Any + Send + Sync {
    /// The tenant's identifier.
    fn tenant_id(&self) -> &TenantId;

    /// The name of the concrete tenant type, for error messages.
    fn type_name(&self) -> &'static str;
}

impl<T: Tenant> AnyTenant for T {
    fn tenant_id(&self) -> &TenantId {
        self.id()
    }

    fn type_name(&self) -> &'static str {
        std::any::type_name::<T>()
    }
}

impl dyn AnyTenant {
    /// Returns the tenant as `&T` if it is a `T`.
    #[must_use]
    pub fn downcast_ref<T: Tenant>(&self) -> Option<&T> {
        (self as &dyn Any).downcast_ref::<T>()
    }

    /// Returns `true` if the tenant is a `T`.
    #[must_use]
    pub fn is<T: Tenant>(&self) -> bool {
        (self as &dyn Any).is::<T>()
    }
}

impl std::fmt::Debug for dyn AnyTenant {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnyTenant")
            .field("id", self.tenant_id())
            .field("type", &self.type_name())
            .finish()
    }
}
