//! Bootstrappers: prepare tenant-scoped resources when tenancy initializes.

use std::pin::Pin;

use crate::context::{ContextBuilder, TenantContext};
use crate::error::BoxError;

/// Prepares tenant-scoped resources when tenancy initializes for a tenant.
///
/// # Nothing global changes
///
/// In frameworks with process-wide state, tenancy setup *changes global state* (the default
/// database connection, the cache prefix) and has to restore it, so the next request starts
/// clean. Here a bootstrapper
/// **inserts a resource into the context** with [`ContextBuilder::insert`], and code reads it back
/// with [`TenantContext::get`]. Nothing global changes, so nothing needs restoring: when the
/// tenant scope ends, the context is dropped.
///
/// [`revert`](Bootstrapper::revert) exists only for side effects outside the process, such as
/// metrics or notifying another service. Most bootstrappers don't implement it.
///
/// Bootstrappers run in registration order. If one fails, the ones that already ran are reverted
/// in reverse order and initialization fails.
///
/// # A note on the signatures
///
/// The methods return `impl Future + Send` instead of being `async fn`, because a plain `async fn`
/// in a trait doesn't promise a `Send` future and couldn't be used from a multi-threaded runtime.
/// You can still write them as `async fn` in your `impl`: the compiler checks the future is
/// `Send`.
///
/// ```
/// use tenantry::{Bootstrapper, BoxError, ContextBuilder};
///
/// /// The tenant's cache key prefix.
/// struct CachePrefix(String);
///
/// struct CachePrefixBootstrapper;
///
/// impl Bootstrapper for CachePrefixBootstrapper {
///     async fn bootstrap(&self, ctx: &mut ContextBuilder) -> Result<(), BoxError> {
///         let prefix = format!("tenant:{}:", ctx.id());
///         ctx.insert(CachePrefix(prefix));
///         Ok(())
///     }
/// }
/// ```
pub trait Bootstrapper: Send + Sync + 'static {
    /// Prepares resources for the tenant being initialized and inserts them into `ctx`.
    ///
    /// Keep this cheap: it runs on every initialization (every request, every job). Prefer
    /// inserting lazy handles over opening connections here.
    fn bootstrap(
        &self,
        ctx: &mut ContextBuilder,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;

    /// Undoes side effects outside the process. Called when tenancy ends, and on bootstrappers
    /// that already ran when a later one fails.
    ///
    /// When a tenant scope is cancelled (its future dropped), this runs on a spawned task and may
    /// finish after other work has started. Don't rely on it for ordering.
    fn revert(&self, ctx: &TenantContext) -> impl Future<Output = ()> + Send {
        let _ = ctx;
        async {}
    }
}

pub(crate) type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Object-safe version of [`Bootstrapper`], so different bootstrappers can live in one list.
///
/// `impl Future` in a trait method makes the trait unusable as `dyn Trait`, because each
/// implementation returns a differently-typed future. This trait boxes the future instead, and
/// the blanket impl below adapts any `Bootstrapper`. The cost is one allocation per call.
pub(crate) trait DynBootstrapper: Send + Sync + 'static {
    fn bootstrap<'a>(&'a self, ctx: &'a mut ContextBuilder) -> BoxFuture<'a, Result<(), BoxError>>;
    fn revert<'a>(&'a self, ctx: &'a TenantContext) -> BoxFuture<'a, ()>;
    fn name(&self) -> &'static str;
}

impl<B: Bootstrapper> DynBootstrapper for B {
    fn bootstrap<'a>(&'a self, ctx: &'a mut ContextBuilder) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(Bootstrapper::bootstrap(self, ctx))
    }

    fn revert<'a>(&'a self, ctx: &'a TenantContext) -> BoxFuture<'a, ()> {
        Box::pin(Bootstrapper::revert(self, ctx))
    }

    fn name(&self) -> &'static str {
        std::any::type_name::<B>()
    }
}
