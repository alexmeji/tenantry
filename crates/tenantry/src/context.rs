//! The tenant context and the task-local that carries it.
//!
//! # How it works
//!
//! The current tenant lives in a [`tokio::task_local!`], not in a global or a thread-local.
//! A Tokio task can start on one thread, suspend at an `.await` and resume on another, so a
//! thread-local could expose one task's tenant to another task that ran on the same thread. A
//! task-local is attached to the *future*: every time Tokio polls the future, the value is
//! installed, and it is removed when the poll returns. No other task can observe it.
//!
//! The context is immutable. Entering a tenant means wrapping a future in a scope; when the
//! future completes, the scope (and the tenant) are gone. There is no global state to revert.

use std::any::{Any, TypeId};
use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;

use crate::{AnyTenant, TenancyError, Tenant, TenantId};

tokio::task_local! {
    static CURRENT: Scope;
}

/// What the current task is running as.
#[derive(Clone)]
pub(crate) enum Scope {
    /// Inside a tenant.
    Tenant(TenantContext),
    /// Inside an explicit central scope.
    Central,
}

impl Scope {
    /// The scope of the current task, if any.
    pub(crate) fn current() -> Option<Self> {
        CURRENT.try_with(Clone::clone).ok()
    }

    /// Runs `fut` inside this scope.
    pub(crate) fn enter<F: Future>(self, fut: F) -> tokio::task::futures::TaskLocalFuture<Self, F> {
        CURRENT.scope(self, fut)
    }

    /// Runs `f` synchronously inside this scope.
    pub(crate) fn enter_sync<R>(self, f: impl FnOnce() -> R) -> R {
        CURRENT.sync_scope(self, f)
    }
}

/// The initialized tenancy of one tenant: the tenant itself plus the resources its bootstrappers
/// prepared (a database handle, a cache prefix…).
///
/// Cloning is cheap (an [`Arc`] clone). A clone keeps everything in the context alive, which is
/// how integrations know a tenant's resources are still in use.
#[derive(Clone)]
pub struct TenantContext {
    inner: Arc<Inner>,
}

struct Inner {
    id: TenantId,
    tenant: Arc<dyn AnyTenant>,
    resources: Resources,
}

impl TenantContext {
    /// The tenant's id.
    #[must_use]
    pub fn id(&self) -> &TenantId {
        &self.inner.id
    }

    /// The tenant, type-erased.
    #[must_use]
    pub fn any_tenant(&self) -> &dyn AnyTenant {
        &*self.inner.tenant
    }

    /// The tenant as your concrete type.
    ///
    /// # Errors
    ///
    /// [`TenancyError::TenantTypeMismatch`] if the tenant is not a `T`.
    pub fn tenant<T: Tenant>(&self) -> Result<&T, TenancyError> {
        self.any_tenant()
            .downcast_ref::<T>()
            .ok_or_else(|| self.mismatch::<T>())
    }

    /// The tenant as an `Arc` of your concrete type, for moving it into other tasks.
    ///
    /// # Errors
    ///
    /// [`TenancyError::TenantTypeMismatch`] if the tenant is not a `T`.
    pub fn tenant_arc<T: Tenant>(&self) -> Result<Arc<T>, TenancyError> {
        let any: Arc<dyn Any + Send + Sync> = self.inner.tenant.clone();
        any.downcast::<T>().map_err(|_| self.mismatch::<T>())
    }

    /// A resource that a bootstrapper put into the context.
    ///
    /// # Errors
    ///
    /// [`TenancyError::MissingResource`] if no bootstrapper inserted an `R`.
    pub fn get<R: Send + Sync + 'static>(&self) -> Result<&R, TenancyError> {
        self.inner
            .resources
            .get::<R>()
            .ok_or(TenancyError::MissingResource {
                type_name: std::any::type_name::<R>(),
            })
    }

    /// Runs `fut` with this context as the current tenant.
    ///
    /// This only installs the context; it does not run bootstrappers or fire events. Use
    /// [`Tenancy::run`](crate::Tenancy::run) to go through the full lifecycle.
    pub async fn scope<F: Future>(&self, fut: F) -> F::Output {
        Scope::Tenant(self.clone()).enter(fut).await
    }

    /// Runs the synchronous closure `f` with this context as the current tenant.
    ///
    /// Integrations use this to re-enter the tenant while polling something outside the original
    /// scope, such as a streaming response body.
    pub fn sync_scope<R>(&self, f: impl FnOnce() -> R) -> R {
        Scope::Tenant(self.clone()).enter_sync(f)
    }

    fn mismatch<T>(&self) -> TenancyError {
        TenancyError::TenantTypeMismatch {
            expected: std::any::type_name::<T>(),
            actual: self.inner.tenant.type_name(),
        }
    }
}

impl fmt::Debug for TenantContext {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantContext")
            .field("id", &self.inner.id)
            .field("resources", &self.inner.resources.len())
            .finish_non_exhaustive()
    }
}

/// The context being built while tenancy initializes. Bootstrappers receive it and insert their
/// resources.
pub struct ContextBuilder {
    id: TenantId,
    tenant: Arc<dyn AnyTenant>,
    resources: Resources,
}

impl ContextBuilder {
    pub(crate) fn new(tenant: Arc<dyn AnyTenant>) -> Self {
        Self {
            id: tenant.tenant_id().clone(),
            tenant,
            resources: Resources::default(),
        }
    }

    /// The id of the tenant being initialized.
    #[must_use]
    pub fn id(&self) -> &TenantId {
        &self.id
    }

    /// The tenant being initialized.
    #[must_use]
    pub fn tenant(&self) -> &dyn AnyTenant {
        &*self.tenant
    }

    /// Puts a resource into the context, replacing any previous value of the same type.
    pub fn insert<R: Send + Sync + 'static>(&mut self, resource: R) {
        self.resources.insert(resource);
    }

    /// A resource inserted by an earlier bootstrapper.
    #[must_use]
    pub fn get<R: Send + Sync + 'static>(&self) -> Option<&R> {
        self.resources.get::<R>()
    }

    pub(crate) fn build(self) -> TenantContext {
        TenantContext {
            inner: Arc::new(Inner {
                id: self.id,
                tenant: self.tenant,
                resources: self.resources,
            }),
        }
    }
}

impl fmt::Debug for ContextBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ContextBuilder")
            .field("id", &self.id)
            .field("resources", &self.resources.len())
            .finish_non_exhaustive()
    }
}

/// A map from type to value. Keys are types, never strings, so two resources can't collide.
#[derive(Default)]
struct Resources(HashMap<TypeId, Box<dyn Any + Send + Sync>>);

impl Resources {
    fn insert<R: Send + Sync + 'static>(&mut self, value: R) {
        self.0.insert(TypeId::of::<R>(), Box::new(value));
    }

    fn get<R: Send + Sync + 'static>(&self) -> Option<&R> {
        self.0.get(&TypeId::of::<R>())?.downcast_ref::<R>()
    }

    fn len(&self) -> usize {
        self.0.len()
    }
}

/// The current tenant context.
///
/// # Errors
///
/// - [`TenancyError::NoTenant`] outside any tenant scope.
/// - [`TenancyError::CentralScope`] inside [`Tenancy::central`](crate::Tenancy::central).
pub fn current() -> Result<TenantContext, TenancyError> {
    match Scope::current() {
        Some(Scope::Tenant(ctx)) => Ok(ctx),
        Some(Scope::Central) => Err(TenancyError::CentralScope),
        None => Err(TenancyError::NoTenant),
    }
}

/// The current tenant as your concrete type.
///
/// # Errors
///
/// The errors of [`current`], plus [`TenancyError::TenantTypeMismatch`] if the tenant is not a
/// `T`.
pub fn current_tenant<T: Tenant>() -> Result<Arc<T>, TenancyError> {
    current()?.tenant_arc::<T>()
}

/// The current tenant context, or `None`. For code that works both with and without a tenant.
///
/// Prefer [`current`] whenever the code needs a tenant: it fails closed.
#[must_use]
pub fn try_current() -> Option<TenantContext> {
    current().ok()
}
