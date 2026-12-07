//! Carrying the tenant context into spawned tasks.
//!
//! `tokio::spawn` starts a new task **without** the parent's task-locals. Code in that task that
//! needs a tenant fails with [`TenancyError::NoTenant`]: it fails closed and never touches another
//! tenant's data, but the work doesn't get done. The helpers here carry the context over.
//!
//! Propagation is cheap: it clones an `Arc`. Bootstrappers don't run again, and the child task
//! keeps the tenant's resources alive for as long as it runs.

use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::task::JoinHandle;
use tokio::task::futures::TaskLocalFuture;

use crate::context::{Scope, TenantContext, current};
use crate::error::TenancyError;

/// Spawns `fut` on the Tokio runtime in the current tenant scope.
///
/// A drop-in replacement for [`tokio::spawn`]. The child task runs as the same tenant as the
/// caller, or in the central scope if the caller is in one. Called outside any scope, it behaves
/// exactly like `tokio::spawn`: the child has no tenant, and tenant lookups in it fail.
///
/// # Panics
///
/// Like [`tokio::spawn`], panics if called outside a Tokio runtime.
#[track_caller]
pub fn spawn<F>(fut: F) -> JoinHandle<F::Output>
where
    F: Future + Send + 'static,
    F::Output: Send + 'static,
{
    match Scope::current() {
        Some(scope) => tokio::spawn(scope.enter(fut)),
        None => tokio::spawn(fut),
    }
}

/// Runs the blocking closure `f` on Tokio's blocking thread pool in the current tenant scope.
///
/// A drop-in replacement for [`tokio::task::spawn_blocking`].
///
/// # Panics
///
/// Like [`tokio::task::spawn_blocking`], panics if called outside a Tokio runtime.
#[track_caller]
pub fn spawn_blocking<F, R>(f: F) -> JoinHandle<R>
where
    F: FnOnce() -> R + Send + 'static,
    R: Send + 'static,
{
    match Scope::current() {
        Some(scope) => tokio::task::spawn_blocking(move || scope.enter_sync(f)),
        None => tokio::task::spawn_blocking(f),
    }
}

/// Extension methods to run a future as a tenant, in the style of `tracing::Instrument`.
///
/// Useful with `JoinSet`, `select!` or any API that takes a future rather than spawning it:
///
/// ```no_run
/// # async fn work() {}
/// # async fn example() -> Result<(), tenantry::TenancyError> {
/// use tenantry::FutureExt as _;
///
/// let mut set = tokio::task::JoinSet::new();
/// set.spawn(work().in_current_tenant()?);
/// # Ok(()) }
/// ```
pub trait FutureExt: Future + Sized {
    /// Runs this future with `ctx` as the current tenant.
    fn in_tenant(self, ctx: TenantContext) -> Scoped<Self> {
        Scoped {
            inner: Scope::Tenant(ctx).enter(self),
        }
    }

    /// Runs this future as the current tenant.
    ///
    /// # Errors
    ///
    /// Fails closed with the errors of [`current`] if there is no current tenant, so the mistake
    /// surfaces where the future is created rather than deep inside it.
    fn in_current_tenant(self) -> Result<Scoped<Self>, TenancyError> {
        Ok(self.in_tenant(current()?))
    }
}

impl<F: Future> FutureExt for F {}

pin_project_lite::pin_project! {
    /// A future running inside a tenant scope. Created by [`FutureExt`].
    #[must_use = "futures do nothing unless polled"]
    pub struct Scoped<F> {
        #[pin]
        inner: TaskLocalFuture<Scope, F>,
    }
}

impl<F: Future> Future for Scoped<F> {
    type Output = F::Output;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().inner.poll(cx)
    }
}

impl<F> std::fmt::Debug for Scoped<F> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Scoped").finish_non_exhaustive()
    }
}
