//! [`Tenancy`]: the entry point.

use std::fmt;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, Weak};

use crate::fleet::ForEachTenant;
use crate::job::{JobError, TenantEnvelope};

use futures_util::FutureExt as _;
use tracing::Instrument as _;

use crate::bootstrap::{Bootstrapper, DynBootstrapper};
use crate::context::{ContextBuilder, Scope, TenantContext};
use crate::error::TenancyError;
use crate::event::{DynListener, EndReason, Listener, TenancyEvent};
use crate::store::TenantStore;
use crate::{AnyTenant, Tenant, TenantId};

/// The entry point: runs code as a tenant, and creates and deletes tenants.
///
/// Build one at startup with [`Tenancy::builder`] and share it (cloning is cheap: it's an `Arc`).
///
/// ```
/// use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
///
/// #[derive(Clone)]
/// struct Hotel { id: TenantId }
/// impl Tenant for Hotel {
///     fn id(&self) -> &TenantId { &self.id }
/// }
///
/// # #[tokio::main(flavor = "current_thread")]
/// # async fn main() -> Result<(), tenantry::TenancyError> {
/// let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();
/// let id: TenantId = "acme".parse().unwrap();
/// tenancy.create(Hotel { id: id.clone() }).await?;
///
/// let name = tenancy
///     .run_by_id(&id, async { tenantry::current().map(|ctx| ctx.id().to_string()) })
///     .await??;
/// assert_eq!(name, "acme");
///
/// // Outside the scope there is no tenant: fail-closed.
/// assert!(tenantry::current().is_err());
/// # Ok(()) }
/// ```
pub struct Tenancy<S> {
    inner: Arc<Inner<S>>,
}

struct Inner<S> {
    store: S,
    bootstrappers: Vec<Box<dyn DynBootstrapper>>,
    listeners: Vec<Box<dyn DynListener>>,
    spawner: Option<Spawner>,
}

/// Starts a task for [`Tenancy`]'s own background work. See [`TenancyBuilder::spawner`].
pub type Spawner = Arc<
    dyn Fn(futures_util::future::BoxFuture<'static, ()>) -> tokio::task::JoinHandle<()>
        + Send
        + Sync,
>;

impl<S> Clone for Tenancy<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<S> fmt::Debug for Tenancy<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Tenancy")
            .field(
                "bootstrappers",
                &self
                    .inner
                    .bootstrappers
                    .iter()
                    .map(|b| b.name())
                    .collect::<Vec<_>>(),
            )
            .field("listeners", &self.inner.listeners.len())
            .finish_non_exhaustive()
    }
}

impl<S: TenantStore> Tenancy<S> {
    /// Starts building a `Tenancy` over `store`.
    pub fn builder(store: S) -> TenancyBuilder<S> {
        TenancyBuilder {
            store,
            bootstrappers: Vec::new(),
            listeners: Vec::new(),
            spawner: None,
        }
    }

    /// The tenant store.
    pub fn store(&self) -> &S {
        &self.inner.store
    }

    /// Runs `fut` in a task of its own, through the [spawner](TenancyBuilder::spawner) if one is
    /// set. The returned future yields `fut`'s output, or why the task didn't finish.
    ///
    /// The task never inherits a tenant scope: it works on another tenant (a new one, or one of a
    /// fleet), and must not see the caller's as `current()`. An explicit central scope carries
    /// over.
    pub(crate) fn spawn_task<F>(
        &self,
        fut: F,
    ) -> impl Future<Output = Result<F::Output, TaskError>> + Send + 'static
    where
        F: Future + Send + 'static,
        F::Output: Send + 'static,
    {
        let slot = Arc::new(std::sync::Mutex::new(None));
        let unit = {
            let slot = Arc::clone(&slot);
            async move {
                let output = fut.await;
                *slot
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(output);
            }
        };
        let unit: futures_util::future::BoxFuture<'static, ()> = match Scope::current() {
            Some(Scope::Central) => Box::pin(Scope::Central.enter(unit)),
            Some(Scope::Tenant(_)) | None => Box::pin(unit),
        };
        let handle = match &self.inner.spawner {
            Some(spawner) => spawner(unit),
            None => tokio::spawn(unit),
        };
        async move {
            match handle.await {
                Ok(()) => {}
                Err(join) if join.is_panic() => return Err(TaskError::Panicked(join.into_panic())),
                Err(_) => return Err(TaskError::Unfinished),
            }
            slot.lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
                // A spawner whose handle completes without polling the task to the end (a
                // shutdown `select!`, a timeout).
                .ok_or(TaskError::Unfinished)
        }
    }

    /// Initializes tenancy for `tenant`, runs `fut` as that tenant, then ends tenancy.
    ///
    /// Scopes nest: running another tenant inside
    /// `fut` switches to it for the inner future only, and the outer tenant is back afterwards.
    ///
    /// `fut` also runs inside a `tracing` span carrying the tenant id.
    ///
    /// If `fut` panics, tenancy ends with [`EndReason::Panicked`] and the panic is resumed. If the
    /// returned future is dropped before completing, tenancy ends with [`EndReason::Cancelled`]
    /// on a spawned task.
    ///
    /// # Errors
    ///
    /// The errors of [`initialize`](Self::initialize). Errors from `fut` itself are in its output.
    pub async fn run<F: Future>(
        &self,
        tenant: S::Tenant,
        fut: F,
    ) -> Result<F::Output, TenancyError> {
        let ctx = self.initialize(tenant).await?;
        Ok(self.run_in(ctx, fut).await)
    }

    /// Like [`run`](Self::run), loading the tenant from the store first.
    ///
    /// # Errors
    ///
    /// [`TenancyError::NotFound`] if the tenant doesn't exist (for instance, it was deleted after a
    /// job was enqueued), plus the errors of [`initialize`](Self::initialize).
    pub async fn run_by_id<F: Future>(
        &self,
        id: &TenantId,
        fut: F,
    ) -> Result<F::Output, TenancyError> {
        let tenant = self
            .inner
            .store
            .find(id)
            .await?
            .ok_or(TenancyError::NotFound)?;
        self.run(tenant, fut).await
    }

    /// Starts a fleet run: work for every tenant, or for some of them, with bounded concurrency.
    /// See [`fleet`](crate::fleet).
    pub fn for_each_tenant(&self) -> ForEachTenant<S> {
        ForEachTenant::new(self.clone())
    }

    /// Runs a background job for the tenant in `envelope`: reloads the tenant from the store,
    /// initializes a fresh tenant scope, runs `f(job)` inside it, and ends the scope.
    ///
    /// `f` is called inside the scope, so even code it runs before its first `.await` sees the
    /// tenant.
    ///
    /// # Errors
    ///
    /// [`JobError::TenantGone`] if the tenant was deleted since the job was enqueued (permanent:
    /// don't retry), and [`JobError::Tenancy`] if loading or initializing failed.
    pub async fn run_job<J, F, Fut>(
        &self,
        envelope: TenantEnvelope<J>,
        f: F,
    ) -> Result<Fut::Output, JobError>
    where
        F: FnOnce(J) -> Fut,
        Fut: Future,
    {
        let TenantEnvelope { tenant, job } = envelope;
        match self.run_by_id(&tenant, async move { f(job).await }).await {
            Ok(output) => Ok(output),
            Err(TenancyError::NotFound) => Err(JobError::TenantGone(tenant)),
            Err(err) => Err(JobError::Tenancy(err)),
        }
    }

    /// Runs `fut` in an explicit central scope.
    ///
    /// Inside it, [`current`](crate::current) returns [`TenancyError::CentralScope`] rather than
    /// [`TenancyError::NoTenant`], which makes "this code intentionally runs without a tenant"
    /// visible in errors and logs. Use it for admin work and fleet orchestration.
    pub async fn central<F: Future>(&self, fut: F) -> F::Output {
        Scope::Central.enter(fut).await
    }

    /// Initializes tenancy for `tenant` and returns its context, without entering it.
    ///
    /// For integrations that manage the scope themselves. Every successful `initialize` should be
    /// paired with [`end`](Self::end).
    ///
    /// # Errors
    ///
    /// - [`TenancyError::Listener`] if an `Initializing` listener rejects it.
    /// - [`TenancyError::Bootstrap`] if a bootstrapper fails. The bootstrappers that already ran
    ///   are reverted, in reverse order.
    pub async fn initialize(&self, tenant: S::Tenant) -> Result<TenantContext, TenancyError> {
        let tenant: Arc<dyn AnyTenant> = Arc::new(tenant);
        self.dispatch(&TenancyEvent::Initializing { tenant: &*tenant })
            .await?;

        // Reverts the bootstrappers that ran if this future is dropped or panics before it
        // returns.
        let mut guard = InitGuard {
            tenancy: self.clone(),
            state: Some(InitState::Building(ContextBuilder::new(tenant), 0)),
        };
        for (i, bootstrapper) in self.inner.bootstrappers.iter().enumerate() {
            let Some(InitState::Building(builder, done)) = guard.state.as_mut() else {
                unreachable!("still building")
            };
            *done = i;
            if let Err(source) = bootstrapper.bootstrap(builder).await {
                let Some(InitState::Building(builder, _)) = guard.state.take() else {
                    unreachable!("still building")
                };
                let id = builder.id().clone();
                // Revert what already ran. Reverts see the resources inserted so far.
                let partial = builder.build();
                for done in self.inner.bootstrappers[..i].iter().rev() {
                    done.revert(&partial).await;
                }
                return Err(TenancyError::Bootstrap {
                    bootstrapper: bootstrapper.name(),
                    tenant: id,
                    source,
                });
            }
        }

        let Some(InitState::Building(builder, _)) = guard.state.take() else {
            unreachable!("still building")
        };
        let ctx = builder.build();
        guard.state = Some(InitState::Built(ctx.clone()));
        tracing::debug!(tenant = %ctx.id(), "tenancy initialized");
        let initialized = self
            .dispatch(&TenancyEvent::Initialized { ctx: &ctx })
            .await;
        if let Err(err) = initialized {
            guard.state = None;
            for bootstrapper in self.inner.bootstrappers.iter().rev() {
                bootstrapper.revert(&ctx).await;
            }
            return Err(err);
        }
        guard.state = None;
        Ok(ctx)
    }

    /// Ends tenancy for `ctx`: fires `Ending`, reverts bootstrappers in reverse order, fires
    /// `Ended`.
    ///
    /// A panic in a listener or a revert doesn't stop the others: every step runs, then the first
    /// panic is resumed.
    pub async fn end(&self, ctx: TenantContext, reason: EndReason) {
        let mut panic = None;
        // Neither event is blocking, so dispatch can't fail here.
        let ending = AssertUnwindSafe(self.dispatch(&TenancyEvent::Ending { ctx: &ctx, reason }))
            .catch_unwind()
            .await;
        if let Err(payload) = ending {
            panic.get_or_insert(payload);
        }
        for bootstrapper in self.inner.bootstrappers.iter().rev() {
            if let Err(payload) = AssertUnwindSafe(bootstrapper.revert(&ctx))
                .catch_unwind()
                .await
            {
                panic.get_or_insert(payload);
            }
        }
        let id = ctx.id().clone();
        drop(ctx);
        let ended = AssertUnwindSafe(self.dispatch(&TenancyEvent::Ended { id: &id, reason }))
            .catch_unwind()
            .await;
        if let Err(payload) = ended {
            panic.get_or_insert(payload);
        }
        tracing::debug!(tenant = %id, ?reason, "tenancy ended");
        if let Some(payload) = panic {
            std::panic::resume_unwind(payload);
        }
    }

    /// Creates a tenant: fires `Creating`, inserts it into the store, fires `Created`.
    ///
    /// Creation is all-or-nothing. If a `Created` listener fails (for example, provisioning the
    /// tenant's database), the tenant is deleted from the store again and the error is returned.
    /// Listeners that create external resources should clean up after themselves when they fail.
    ///
    /// Once the tenant is inserted, creation runs to the end in its own task, even if the caller
    /// is cancelled (a client disconnecting mid-signup): it either completes or rolls back, and
    /// never leaves a stored tenant whose `Created` listeners didn't run.
    ///
    /// # Errors
    ///
    /// [`TenancyError::Listener`] if a `Creating` or `Created` listener fails, and
    /// [`TenancyError::Store`] if the store fails (including when the id already exists).
    pub async fn create(&self, tenant: S::Tenant) -> Result<(), TenancyError> {
        self.dispatch(&TenancyEvent::Creating { tenant: &tenant })
            .await?;
        let this = self.clone();
        let id = tenant.id().clone();
        let inserted = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let finish = self.spawn_task({
            let inserted = Arc::clone(&inserted);
            async move {
            this.inner.store.insert(&tenant).await?;
            inserted.store(true, std::sync::atomic::Ordering::SeqCst);
            if let Err(err) = this
                .dispatch(&TenancyEvent::Created { tenant: &tenant })
                .await
            {
                tracing::warn!(tenant = %tenant.id(), "tenant creation failed after insert, rolling back");
                if let Err(rollback) = this.inner.store.delete(tenant.id()).await {
                    tracing::error!(
                        tenant = %tenant.id(),
                        error = &rollback as &dyn std::error::Error,
                        "could not roll back the tenant record"
                    );
                }
                return Err(err);
            }
            Ok(())
            }
        });
        match finish.await {
            Ok(result) => result,
            Err(TaskError::Panicked(panic)) => std::panic::resume_unwind(panic),
            // The runtime shut down under the task, or the spawner dropped it. The `Created`
            // listeners may not have run: remove the record, as a failed listener would.
            Err(TaskError::Unfinished) => {
                if inserted.load(std::sync::atomic::Ordering::SeqCst) {
                    tracing::warn!(tenant = %id, "tenant creation didn't finish, rolling back");
                    if let Err(rollback) = self.inner.store.delete(&id).await {
                        tracing::error!(
                            tenant = %id,
                            error = &rollback as &dyn std::error::Error,
                            "could not roll back the tenant record"
                        );
                    }
                }
                Err(TenancyError::Listener {
                    event: "created",
                    source: "the task running the creation ended before it finished".into(),
                })
            }
        }
    }

    /// Updates a tenant: fires `Updating`, replaces it in the store, fires `Updated`. Listeners
    /// get the tenant as stored before and after.
    ///
    /// Scopes already running keep the tenant they started with; new ones see the update (after
    /// the TTL in other processes' [`CachedStore`](crate::CachedStore), unless they listen for
    /// changes).
    ///
    /// # Errors
    ///
    /// [`TenancyError::NotFound`] if the tenant doesn't exist, [`TenancyError::Listener`] if an
    /// `Updating` listener rejects it, and [`TenancyError::Store`] if the store fails (including
    /// [`StoreError::Unsupported`](crate::StoreError::Unsupported) for stores without updates).
    pub async fn update(&self, tenant: S::Tenant) -> Result<(), TenancyError> {
        let Some(previous) = self.inner.store.find(tenant.id()).await? else {
            return Err(TenancyError::NotFound);
        };
        self.dispatch(&TenancyEvent::Updating {
            previous: &previous,
            tenant: &tenant,
        })
        .await?;
        if !self.inner.store.update(&tenant).await? {
            return Err(TenancyError::NotFound);
        }
        let _ = self
            .dispatch(&TenancyEvent::Updated {
                previous: &previous,
                tenant: &tenant,
            })
            .await;
        Ok(())
    }

    /// Deletes a tenant: fires `Deleting`, deletes it from the store, fires `Deleted`.
    ///
    /// Integrations that own per-tenant resources (such as a database) listen to these events.
    ///
    /// # Errors
    ///
    /// [`TenancyError::NotFound`] if the tenant doesn't exist, [`TenancyError::Listener`] if a
    /// `Deleting` listener rejects it, and [`TenancyError::Store`] if the store fails.
    pub async fn delete(&self, id: &TenantId) -> Result<(), TenancyError> {
        if self.inner.store.find(id).await?.is_none() {
            return Err(TenancyError::NotFound);
        }
        self.dispatch(&TenancyEvent::Deleting { id }).await?;
        if !self.inner.store.delete(id).await? {
            return Err(TenancyError::NotFound);
        }
        let _ = self.dispatch(&TenancyEvent::Deleted { id }).await;
        Ok(())
    }

    /// Dispatches `event` to every listener.
    ///
    /// The library calls this for its own events; integrations call it for theirs (such as
    /// [`TenancyEvent::DatabaseCreated`]). See [`TenancyEvent`] for the error policy.
    ///
    /// # Errors
    ///
    /// [`TenancyError::Listener`] with the first listener error, for blocking events only.
    pub async fn dispatch(&self, event: &TenancyEvent<'_>) -> Result<(), TenancyError> {
        for listener in &self.inner.listeners {
            if let Err(source) = listener.handle(event).await {
                if event.is_blocking() {
                    return Err(TenancyError::Listener {
                        event: event.name(),
                        source,
                    });
                }
                tracing::error!(
                    event = event.name(),
                    tenant = %event.tenant_id(),
                    error = &*source as &dyn std::error::Error,
                    "tenancy listener failed"
                );
            }
        }
        Ok(())
    }

    async fn run_in<F: Future>(&self, ctx: TenantContext, fut: F) -> F::Output {
        let span = tracing::info_span!("tenant", tenant = %ctx.id());
        let mut guard = EndGuard {
            tenancy: self.clone(),
            ctx: Some(ctx.clone()),
        };

        // `AssertUnwindSafe`: we never observe `fut`'s state after a panic; we only run the
        // tenancy teardown, then resume the panic.
        let result = Scope::Tenant(ctx)
            .enter(AssertUnwindSafe(fut).catch_unwind())
            .instrument(span)
            .await;

        let ctx = guard.disarm();
        match result {
            Ok(output) => {
                self.end(ctx, EndReason::Completed).await;
                output
            }
            Err(panic) => {
                self.end(ctx, EndReason::Panicked).await;
                std::panic::resume_unwind(panic)
            }
        }
    }
}

/// Why a task started by [`Tenancy::spawn_task`] didn't yield an output.
pub(crate) enum TaskError {
    /// The task panicked; the payload, to resume.
    Panicked(Box<dyn std::any::Any + Send + 'static>),
    /// The task was cancelled or dropped before it finished.
    Unfinished,
}

/// What [`Tenancy::initialize`] has set up so far.
enum InitState {
    /// Bootstrapping, with the number of bootstrappers that completed.
    Building(ContextBuilder, usize),
    /// Every bootstrapper ran; `Initialized` is being dispatched.
    Built(TenantContext),
}

/// Reverts the bootstrappers that ran if [`Tenancy::initialize`] is dropped (cancelled) or
/// unwinds (a panicking bootstrapper or listener) before it returns.
///
/// Rust has no async `Drop`, so the reverts run on a spawned task, best-effort like
/// [`EndGuard`].
struct InitGuard<S: TenantStore> {
    tenancy: Tenancy<S>,
    state: Option<InitState>,
}

impl<S: TenantStore> Drop for InitGuard<S> {
    fn drop(&mut self) {
        let Some(state) = self.state.take() else {
            return;
        };
        let (ctx, done) = match state {
            InitState::Building(builder, done) => (builder.build(), done),
            InitState::Built(ctx) => {
                let all = self.tenancy.inner.bootstrappers.len();
                (ctx, all)
            }
        };
        if done == 0 {
            return;
        }
        let tenancy = self.tenancy.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                for bootstrapper in tenancy.inner.bootstrappers[..done].iter().rev() {
                    bootstrapper.revert(&ctx).await;
                }
            });
        }
    }
}

/// Ends tenancy if the scoped future is dropped before it completes.
///
/// Rust has no async `Drop`, so the teardown is spawned onto the runtime. It is best-effort: it
/// can't run if the runtime is shutting down.
struct EndGuard<S: TenantStore> {
    tenancy: Tenancy<S>,
    ctx: Option<TenantContext>,
}

impl<S: TenantStore> EndGuard<S> {
    fn disarm(&mut self) -> TenantContext {
        self.ctx
            .take()
            .unwrap_or_else(|| unreachable!("EndGuard disarmed twice"))
    }
}

impl<S: TenantStore> Drop for EndGuard<S> {
    fn drop(&mut self) {
        let Some(ctx) = self.ctx.take() else { return };
        match tokio::runtime::Handle::try_current() {
            Ok(handle) => {
                let tenancy = self.tenancy.clone();
                handle.spawn(async move { tenancy.end(ctx, EndReason::Cancelled).await });
            }
            Err(_) => {
                tracing::warn!(tenant = %ctx.id(), "tenant scope cancelled outside a runtime; teardown skipped");
            }
        }
    }
}

/// Builds a [`Tenancy`]. Created by [`Tenancy::builder`].
pub struct TenancyBuilder<S> {
    store: S,
    bootstrappers: Vec<Box<dyn DynBootstrapper>>,
    listeners: Vec<ListenerSpec<S>>,
    spawner: Option<Spawner>,
}

/// A listener, or a function that builds one once the [`Events`] handle exists.
enum ListenerSpec<S> {
    Ready(Box<dyn DynListener>),
    Deferred(Box<dyn FnOnce(Events<S>) -> Box<dyn DynListener> + Send>),
}

impl<S: TenantStore> TenancyBuilder<S> {
    /// Adds a bootstrapper. Bootstrappers run in the order they are added.
    #[must_use]
    pub fn bootstrapper(mut self, bootstrapper: impl Bootstrapper) -> Self {
        self.bootstrappers.push(Box::new(bootstrapper));
        self
    }

    /// Adds a listener. Listeners are called in the order they are added.
    #[must_use]
    pub fn listener(mut self, listener: impl Listener) -> Self {
        self.listeners.push(ListenerSpec::Ready(Box::new(listener)));
        self
    }

    /// Adds a listener that dispatches events of its own, such as an integration that provisions
    /// a database on `Created` and then reports `DatabaseCreated`.
    ///
    /// A listener is built before the `Tenancy` it belongs to, so it can't hold a `Tenancy`. Instead
    /// `make` receives an [`Events`] handle, which dispatches through the `Tenancy` once it exists.
    #[must_use]
    pub fn listener_with<L, F>(mut self, make: F) -> Self
    where
        L: Listener,
        F: FnOnce(Events<S>) -> L + Send + 'static,
    {
        self.listeners
            .push(ListenerSpec::Deferred(Box::new(move |events| {
                Box::new(make(events)) as Box<dyn DynListener>
            })));
        self
    }

    /// Starts the tasks that `Tenancy` runs its own work in (a tenant's creation, which runs to
    /// the end even if the caller is cancelled, and each tenant of a fleet run) with `spawn`
    /// instead of [`tokio::spawn`].
    ///
    /// For frameworks that keep their own context in task-locals, which a plain `tokio::spawn`
    /// loses: listeners and fleet work then run inside it. The tenant scope is carried over
    /// either way.
    ///
    /// ```no_run
    /// # use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
    /// # #[derive(Clone)] struct Hotel { id: TenantId }
    /// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
    /// # fn my_framework_spawn(f: futures_util::future::BoxFuture<'static, ()>) -> tokio::task::JoinHandle<()> { tokio::spawn(f) }
    /// let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
    ///     .spawner(|task| my_framework_spawn(task))
    ///     .build();
    /// ```
    #[must_use]
    pub fn spawner<F>(mut self, spawn: F) -> Self
    where
        F: Fn(futures_util::future::BoxFuture<'static, ()>) -> tokio::task::JoinHandle<()>
            + Send
            + Sync
            + 'static,
    {
        self.spawner = Some(Arc::new(spawn));
        self
    }

    /// Builds the `Tenancy`.
    #[must_use]
    pub fn build(self) -> Tenancy<S> {
        // `new_cyclic` hands us a `Weak` pointer to the `Inner` being built, so deferred listeners
        // can point back at it without creating a reference cycle (which would leak memory).
        let inner = Arc::new_cyclic(|weak| Inner {
            store: self.store,
            bootstrappers: self.bootstrappers,
            listeners: self
                .listeners
                .into_iter()
                .map(|spec| match spec {
                    ListenerSpec::Ready(listener) => listener,
                    ListenerSpec::Deferred(make) => make(Events {
                        inner: Weak::clone(weak),
                    }),
                })
                .collect(),
            spawner: self.spawner,
        });
        Tenancy { inner }
    }
}

/// A handle for dispatching [`TenancyEvent`]s from inside a listener. See
/// [`TenancyBuilder::listener_with`].
pub struct Events<S> {
    inner: Weak<Inner<S>>,
}

impl<S> Clone for Events<S> {
    fn clone(&self) -> Self {
        Self {
            inner: Weak::clone(&self.inner),
        }
    }
}

impl<S> fmt::Debug for Events<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Events").finish_non_exhaustive()
    }
}

impl<S: TenantStore> Events<S> {
    /// The `Tenancy` this handle belongs to, or `None` if it has been dropped (or isn't built
    /// yet).
    #[must_use]
    pub fn tenancy(&self) -> Option<Tenancy<S>> {
        self.inner.upgrade().map(|inner| Tenancy { inner })
    }

    /// Dispatches `event`, with the same rules as [`Tenancy::dispatch`]. Does nothing if the
    /// `Tenancy` has been dropped.
    ///
    /// # Errors
    ///
    /// The errors of [`Tenancy::dispatch`].
    pub async fn dispatch(&self, event: &TenancyEvent<'_>) -> Result<(), TenancyError> {
        match self.inner.upgrade() {
            Some(inner) => Tenancy { inner }.dispatch(event).await,
            None => Ok(()),
        }
    }
}

impl<S> fmt::Debug for TenancyBuilder<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyBuilder")
            .field("bootstrappers", &self.bootstrappers.len())
            .field("listeners", &self.listeners.len())
            .finish_non_exhaustive()
    }
}
