//! Fleet operations: running work, or migrations, for every tenant.
//!
//! ```no_run
//! # #[derive(Clone)] struct Hotel { id: tenantry::TenantId }
//! # impl tenantry::Tenant for Hotel { fn id(&self) -> &tenantry::TenantId { &self.id } }
//! # async fn example(tenancy: tenantry::Tenancy<tenantry::InMemoryStore<Hotel>>) {
//! let report = tenancy
//!     .for_each_tenant()
//!     .concurrency(8)
//!     .run(|ctx| async move {
//!         // Runs inside the tenant's scope, with every bootstrapper applied.
//!         println!("tenant {}", ctx.id());
//!         Ok(())
//!     })
//!     .await;
//!
//! for (id, error) in report.failed() {
//!     eprintln!("{id}: {error}");
//! }
//! # }
//! ```
//!
//! Each tenant runs in its own Tokio task. Concurrency is bounded by
//! [`concurrency`](ForEachTenant::concurrency), and a panic is reported as that tenant's failure
//! rather than ending the whole run. By default the run is fail-fast: after the first failure no
//! new tenant starts (they are reported as skipped), while the ones already running finish.

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use futures_util::StreamExt as _;
use futures_util::future::BoxFuture;

use crate::context::current;
use crate::error::{BoxError, StoreError, TenancyError};
use crate::id::TenantId;
use crate::store::TenantStore;
use crate::tenancy::{TaskError, Tenancy};
use crate::tenant::Tenant;

/// The default number of tenants processed at once.
const DEFAULT_CONCURRENCY: usize = 4;

/// A fleet run being configured. Created by [`Tenancy::for_each_tenant`].
#[must_use = "a fleet run does nothing until `run` or `each` is awaited"]
pub struct ForEachTenant<S> {
    tenancy: Tenancy<S>,
    concurrency: usize,
    only: Option<Vec<TenantId>>,
    continue_on_error: bool,
}

type Job<T, R> = Arc<dyn Fn(T) -> BoxFuture<'static, Result<R, BoxError>> + Send + Sync>;

impl<S: TenantStore> ForEachTenant<S> {
    pub(crate) fn new(tenancy: Tenancy<S>) -> Self {
        Self {
            tenancy,
            concurrency: DEFAULT_CONCURRENCY,
            only: None,
            continue_on_error: false,
        }
    }

    /// How many tenants are processed at once (default 4, at least 1).
    ///
    /// Database work is bounded twice: by this, and by the connection budget of the pools the
    /// work uses.
    pub fn concurrency(mut self, n: usize) -> Self {
        self.concurrency = n.max(1);
        self
    }

    /// Only these tenants, in this order. An id that doesn't exist is
    /// reported as a failure.
    pub fn only(mut self, ids: impl IntoIterator<Item = TenantId>) -> Self {
        self.only = Some(ids.into_iter().collect());
        self
    }

    /// Keep starting tenants after a failure (the default is to stop).
    pub fn continue_on_error(mut self) -> Self {
        self.continue_on_error = true;
        self
    }

    /// The `Tenancy` this run belongs to, for integrations that build on [`each`](Self::each).
    #[must_use]
    pub fn tenancy(&self) -> &Tenancy<S> {
        &self.tenancy
    }

    /// Runs `f` for every tenant, inside the tenant's scope: tenancy is initialized (events and
    /// bootstrappers, as for a request), and `f` receives the context.
    ///
    /// Use this for application work. A tenant whose initialization fails, for
    /// example because a listener vetoes `Initializing`, is reported as failed.
    pub async fn run<F, Fut, R>(self, f: F) -> FleetReport<R>
    where
        F: Fn(crate::TenantContext) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, BoxError>> + Send + 'static,
        R: Send + 'static,
    {
        let tenancy = self.tenancy.clone();
        let f = Arc::new(f);
        let job: Job<S::Tenant, R> = Arc::new(move |tenant| {
            let (tenancy, f) = (tenancy.clone(), Arc::clone(&f));
            Box::pin(async move {
                tenancy
                    .run(tenant, async move {
                        let ctx = current()?;
                        f(ctx).await
                    })
                    .await?
            })
        });
        self.drive(job).await
    }

    /// Runs `f` for every tenant **without** initializing tenancy: `f` receives the tenant, and
    /// there is no tenant scope.
    ///
    /// Use this for maintenance that must not depend on the application's lifecycle, such as
    /// migrations: a maintenance-mode listener that vetoes `Initializing` must not stop the
    /// migration that ends the maintenance.
    pub async fn each<F, Fut, R>(self, f: F) -> FleetReport<R>
    where
        F: Fn(S::Tenant) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R, BoxError>> + Send + 'static,
        R: Send + 'static,
    {
        let f = Arc::new(f);
        let job: Job<S::Tenant, R> = Arc::new(move |tenant| {
            let f = Arc::clone(&f);
            Box::pin(async move { f(tenant).await })
        });
        self.drive(job).await
    }

    async fn drive<R: Send + 'static>(self, job: Job<S::Tenant, R>) -> FleetReport<R> {
        let started = Instant::now();
        let stop = Arc::new(AtomicBool::new(false));
        let mut store_error = None;
        let store = self.tenancy.store();

        // Every source yields `Found(tenant)` or `Missing(id)`.
        let tenants: futures_util::stream::BoxStream<'_, Result<Item<S::Tenant>, StoreError>> =
            match self.only {
                Some(ids) => futures_util::stream::iter(ids)
                    .then(move |id| async move {
                        Ok(match store.find(&id).await? {
                            Some(tenant) => Item::Found(tenant),
                            None => Item::Missing(id),
                        })
                    })
                    .boxed(),
                None => store.all().map(|r| r.map(Item::Found)).boxed(),
            };

        let continue_on_error = self.continue_on_error;
        let mut outcomes: Vec<TenantOutcome<R>> = tenants
            .filter_map(|item| {
                let item = match item {
                    Ok(item) => Some(item),
                    Err(err) => {
                        // A store failure ends the run: the rest of the fleet can't be listed.
                        if store_error.is_none() {
                            store_error = Some(err);
                        }
                        stop.store(true, Ordering::Relaxed);
                        None
                    }
                };
                std::future::ready(item)
            })
            .map(|item| {
                let (job, stop) = (Arc::clone(&job), Arc::clone(&stop));
                let tenancy = self.tenancy.clone();
                async move {
                    let start = Instant::now();
                    let (id, result) = match item {
                        Item::Missing(id) => (id, Outcome::Failed(TenancyError::NotFound.into())),
                        Item::Found(tenant) => {
                            let id = tenant.id().clone();
                            if stop.load(Ordering::Relaxed) {
                                (id, Outcome::Skipped)
                            } else {
                                // A task per tenant: a panic is caught by the `JoinHandle`
                                // instead of unwinding through the whole run.
                                let result = match tenancy.spawn_task(job(tenant)).await {
                                    Ok(Ok(value)) => Outcome::Succeeded(value),
                                    Ok(Err(err)) => Outcome::Failed(err),
                                    Err(TaskError::Panicked(_)) => {
                                        Outcome::Failed("the task panicked".into())
                                    }
                                    Err(TaskError::Unfinished) => {
                                        Outcome::Failed("the task ended before it finished".into())
                                    }
                                };
                                (id, result)
                            }
                        }
                    };
                    if matches!(result, Outcome::Failed(_)) && !continue_on_error {
                        stop.store(true, Ordering::Relaxed);
                    }
                    TenantOutcome {
                        id,
                        elapsed: start.elapsed(),
                        result,
                    }
                }
            })
            .buffer_unordered(self.concurrency)
            .collect()
            .await;

        outcomes.sort_by(|a, b| a.id.as_str().cmp(b.id.as_str()));
        FleetReport {
            outcomes,
            store_error,
            elapsed: started.elapsed(),
        }
    }
}

enum Item<T> {
    Found(T),
    Missing(TenantId),
}

impl<S> fmt::Debug for ForEachTenant<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ForEachTenant")
            .field("concurrency", &self.concurrency)
            .field("only", &self.only)
            .field("continue_on_error", &self.continue_on_error)
            .finish_non_exhaustive()
    }
}

/// What happened to each tenant in a fleet run, sorted by tenant id.
#[derive(Debug)]
#[non_exhaustive]
pub struct FleetReport<R> {
    /// One entry per tenant.
    pub outcomes: Vec<TenantOutcome<R>>,
    /// Set if listing tenants from the store failed; the run stopped there.
    pub store_error: Option<StoreError>,
    /// How long the whole run took.
    pub elapsed: Duration,
}

impl<R> FleetReport<R> {
    /// Tenants that succeeded, with their results.
    pub fn succeeded(&self) -> impl Iterator<Item = (&TenantId, &R)> {
        self.outcomes.iter().filter_map(|o| match &o.result {
            Outcome::Succeeded(value) => Some((&o.id, value)),
            _ => None,
        })
    }

    /// Tenants that failed, with their errors.
    pub fn failed(&self) -> impl Iterator<Item = (&TenantId, &BoxError)> {
        self.outcomes.iter().filter_map(|o| match &o.result {
            Outcome::Failed(err) => Some((&o.id, err)),
            _ => None,
        })
    }

    /// Tenants not started because an earlier tenant failed.
    pub fn skipped(&self) -> impl Iterator<Item = &TenantId> {
        self.outcomes
            .iter()
            .filter(|o| matches!(o.result, Outcome::Skipped))
            .map(|o| &o.id)
    }

    /// Whether every tenant succeeded and the store could be read to the end.
    #[must_use]
    pub fn is_success(&self) -> bool {
        self.store_error.is_none()
            && self
                .outcomes
                .iter()
                .all(|o| matches!(o.result, Outcome::Succeeded(_)))
    }
}

/// What happened to one tenant in a fleet run.
#[derive(Debug)]
#[non_exhaustive]
pub struct TenantOutcome<R> {
    /// The tenant.
    pub id: TenantId,
    /// How long its work took.
    pub elapsed: Duration,
    /// The result.
    pub result: Outcome<R>,
}

/// The result of one tenant's work.
#[derive(Debug)]
#[non_exhaustive]
pub enum Outcome<R> {
    /// The work returned `Ok`.
    Succeeded(R),
    /// The work returned an error, panicked, or the tenant couldn't be loaded or initialized.
    Failed(BoxError),
    /// Not started, because an earlier tenant failed and the run is fail-fast.
    Skipped,
}
