//! An isolation test harness for applications built on [`tenantry`].
//!
//! Tenant isolation is the property a multi-tenant application can least afford to get wrong, and
//! the one ordinary tests check least: a test that runs as one tenant passes whether or not the
//! other tenants' data leaks in. [`IsolationHarness`] runs *your* code as several tenants and
//! checks the property directly:
//!
//! - [`assert_isolated`](IsolationHarness::assert_isolated): what one tenant writes, no other
//!   tenant reads;
//! - [`assert_fails_without_tenant`](IsolationHarness::assert_fails_without_tenant): without a
//!   tenant, your code fails instead of reaching some default database;
//! - [`assert_no_crosstalk`](IsolationHarness::assert_no_crosstalk): under heavy concurrency, every
//!   task stays on its own tenant's connections across `.await` points and spawned tasks.
//!
//! The harness creates its own short-lived tenants, with unique ids, on the [`Isolation`] you
//! give it: database per tenant, schema per tenant, or row-level. It works on a real PostgreSQL
//! server, so it tests what production runs. Assertions panic with a description of the leak,
//! like `assert!`.
//!
//! ```no_run
//! use tenantry_sqlx::TenantDb;
//! use tenantry_test::IsolationHarness;
//! # async fn example(isolation: tenantry_sqlx::Isolation, migrator: &'static sqlx::migrate::Migrator)
//! # -> Result<(), tenantry_sqlx::Error> {
//!
//! let harness = IsolationHarness::builder(isolation)
//!     .tenants(3)
//!     .migrator(migrator)
//!     .build()
//!     .await?;
//!
//! harness
//!     .assert_isolated(
//!         // Write as one tenant...
//!         |_| async {
//!             let mut tx = TenantDb::current()?.begin().await?;
//!             sqlx::query("INSERT INTO rooms (name) VALUES ('101')").execute(&mut *tx).await?;
//!             tx.commit().await?;
//!             Ok::<_, tenantry_sqlx::Error>(())
//!         },
//!         // ...and read as every tenant.
//!         |_| async {
//!             let mut conn = TenantDb::current()?.acquire().await?;
//!             let rooms: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
//!                 .fetch_one(&mut *conn)
//!                 .await?;
//!             Ok::<_, tenantry_sqlx::Error>(rooms)
//!         },
//!     )
//!     .await;
//!
//! harness.cleanup().await?;
//! # Ok(()) }
//! ```

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

use std::fmt;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::future::join_all;
use tenantry::{InMemoryStore, Tenancy, TenancyBuilder, Tenant, TenantId};
use tenantry_sqlx::generic::{Isolation, SqlxBootstrapper, TenantDb};
use tenantry_sqlx::{Backend, MigratorRef, TenantWithDatabase};

/// The tenant type the harness creates when you don't supply your own: just an id.
#[derive(Debug, Clone)]
pub struct TestTenant {
    id: TenantId,
}

impl Tenant for TestTenant {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

impl TenantWithDatabase for TestTenant {}

type Configure<T> =
    Box<dyn FnOnce(TenancyBuilder<InMemoryStore<T>>) -> TenancyBuilder<InMemoryStore<T>> + Send>;

/// Configures an [`IsolationHarness`]. Created by [`IsolationHarness::builder`].
#[must_use = "call `build` to create the harness"]
pub struct HarnessBuilder<T, DB: Backend> {
    isolation: Isolation<DB>,
    tenants: usize,
    migrator: Option<MigratorRef>,
    make: Arc<dyn Fn(TenantId) -> T + Send + Sync>,
    configure: Option<Configure<T>>,
}

impl<T, DB: Backend> fmt::Debug for HarnessBuilder<T, DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HarnessBuilder")
            .field("isolation", &self.isolation)
            .field("tenants", &self.tenants)
            .finish_non_exhaustive()
    }
}

impl<T: Tenant + TenantWithDatabase + Clone, DB: Backend> HarnessBuilder<T, DB> {
    /// How many tenants to create (default 3, at least 2).
    pub fn tenants(mut self, n: usize) -> Self {
        self.tenants = n.max(2);
        self
    }

    /// Migrations to run on each tenant's database or schema after creating it.
    ///
    /// In row-level mode tenants share one schema: set it up (tables and policies) before building
    /// the harness, and don't pass a migrator.
    pub fn migrator(mut self, migrator: impl Into<MigratorRef>) -> Self {
        self.migrator = Some(migrator.into());
        self
    }

    /// Use your own tenant type, built from the id the harness generates.
    ///
    /// Needed when the code under test reads the tenant itself, for example with
    /// `tenantry::current_tenant::<Hotel>()`.
    pub fn tenant_type<U>(
        self,
        make: impl Fn(TenantId) -> U + Send + Sync + 'static,
    ) -> HarnessBuilder<U, DB> {
        HarnessBuilder {
            isolation: self.isolation,
            tenants: self.tenants,
            migrator: self.migrator,
            make: Arc::new(make),
            configure: None,
        }
    }

    /// Adds your own bootstrappers or listeners to the harness's `Tenancy`. The harness already
    /// registers a [`SqlxBootstrapper`] for the isolation.
    pub fn configure(
        mut self,
        configure: impl FnOnce(TenancyBuilder<InMemoryStore<T>>) -> TenancyBuilder<InMemoryStore<T>>
        + Send
        + 'static,
    ) -> Self {
        self.configure = Some(Box::new(configure));
        self
    }

    /// Creates the tenants: provisions each one's database or schema and runs the migrations.
    ///
    /// # Errors
    ///
    /// If provisioning or migrating a tenant fails. Tenants created before the failure are
    /// removed again.
    pub async fn build(self) -> tenantry_sqlx::Result<IsolationHarness<T, DB>> {
        let run = unique_run_id();
        let tenants: Vec<T> = (0..self.tenants)
            .map(|i| {
                let id = format!("iso{run}_{i}")
                    .parse()
                    .unwrap_or_else(|_| unreachable!("generated ids are valid"));
                (self.make)(id)
            })
            .collect();

        let mut created = Vec::with_capacity(tenants.len());
        for tenant in &tenants {
            let step = async {
                self.isolation.provision(tenant).await?;
                created.push(tenant.clone());
                if let Some(migrator) = &self.migrator {
                    self.isolation.migrate(tenant, migrator.get()).await?;
                }
                Ok::<_, tenantry_sqlx::Error>(())
            };
            if let Err(err) = step.await {
                for tenant in &created {
                    let _ = self.isolation.deprovision(tenant).await;
                }
                return Err(err);
            }
        }

        let mut builder = Tenancy::builder(InMemoryStore::with_tenants(tenants.clone()))
            .bootstrapper(SqlxBootstrapper::<T, DB>::new(self.isolation.clone()));
        if let Some(configure) = self.configure {
            builder = configure(builder);
        }
        Ok(IsolationHarness {
            tenancy: builder.build(),
            isolation: self.isolation,
            tenants,
        })
    }
}

/// Runs code as several tenants and checks that their data stays apart.
///
/// See the [crate documentation](crate) for an example.
pub struct IsolationHarness<T, DB: Backend> {
    tenancy: Tenancy<InMemoryStore<T>>,
    isolation: Isolation<DB>,
    tenants: Vec<T>,
}

impl<T, DB: Backend> fmt::Debug for IsolationHarness<T, DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IsolationHarness")
            .field("isolation", &self.isolation)
            .field("tenants", &self.tenants.len())
            .finish_non_exhaustive()
    }
}

impl<DB: Backend> IsolationHarness<TestTenant, DB> {
    /// Starts configuring a harness on `isolation`, with [`TestTenant`] tenants. The engine is
    /// the isolation's: PostgreSQL, MySQL or SQLite.
    pub fn builder(isolation: impl Into<Isolation<DB>>) -> HarnessBuilder<TestTenant, DB> {
        HarnessBuilder {
            isolation: isolation.into(),
            tenants: 3,
            migrator: None,
            make: Arc::new(|id| TestTenant { id }),
            configure: None,
        }
    }
}

impl<T: Tenant + TenantWithDatabase + Clone, DB: Backend> IsolationHarness<T, DB> {
    /// The tenants the harness created.
    pub fn tenants(&self) -> &[T] {
        &self.tenants
    }

    /// The `Tenancy` the harness runs code with.
    pub fn tenancy(&self) -> &Tenancy<InMemoryStore<T>> {
        &self.tenancy
    }

    /// Runs `fut` as the `n`th tenant.
    ///
    /// # Panics
    ///
    /// If there is no `n`th tenant, or tenancy fails to initialize.
    pub async fn run_as<F: Future>(&self, n: usize, fut: F) -> F::Output {
        let tenant = self
            .tenants
            .get(n)
            .expect("no such tenant in the harness")
            .clone();
        let id = tenant.id().clone();
        self.tenancy
            .run(tenant, fut)
            .await
            .unwrap_or_else(|err| panic!("initializing tenancy for `{id}` failed: {err}"))
    }

    /// Checks that what one tenant writes, no other tenant reads.
    ///
    /// For each tenant in turn, as the writer: reads as every tenant, runs `write` as the writer,
    /// and reads as every tenant again. The writer's read must change (otherwise the check would
    /// prove nothing), and every other tenant's read must stay exactly the same.
    ///
    /// Both closures run inside the tenant's scope and receive its id. Writes accumulate, so
    /// `read` should return something a write changes, such as a count.
    ///
    /// # Panics
    ///
    /// On a leak, if the writer can't see its own write, or if a closure returns an error.
    pub async fn assert_isolated<W, WF, R, RF, V, E>(&self, write: W, read: R)
    where
        W: Fn(TenantId) -> WF,
        WF: Future<Output = Result<(), E>>,
        R: Fn(TenantId) -> RF,
        RF: Future<Output = Result<V, E>>,
        V: PartialEq + fmt::Debug,
        E: fmt::Display,
    {
        for writer in 0..self.tenants.len() {
            let before = self.read_all(&read).await;
            let writer_id = self.tenants[writer].id().clone();
            self.run_as(writer, write(writer_id.clone()))
                .await
                .unwrap_or_else(|err| panic!("`write` failed as tenant `{writer_id}`: {err}"));
            let after = self.read_all(&read).await;

            for (n, (before, after)) in before.iter().zip(&after).enumerate() {
                let id = self.tenants[n].id();
                if n == writer {
                    assert!(
                        before != after,
                        "tenant `{id}` can't see its own write (read {after:?} before and after): \
                         `read` doesn't observe what `write` does, so this check proves nothing"
                    );
                } else {
                    assert!(
                        before == after,
                        "ISOLATION LEAK: tenant `{id}` saw a write made by tenant `{writer_id}` \
                         (read {before:?} before the write, {after:?} after)"
                    );
                }
            }
        }
    }

    async fn read_all<R, RF, V, E>(&self, read: &R) -> Vec<V>
    where
        R: Fn(TenantId) -> RF,
        RF: Future<Output = Result<V, E>>,
        E: fmt::Display,
    {
        let mut values = Vec::with_capacity(self.tenants.len());
        for (n, tenant) in self.tenants.iter().enumerate() {
            let id = tenant.id().clone();
            let value = self
                .run_as(n, read(id.clone()))
                .await
                .unwrap_or_else(|err| panic!("`read` failed as tenant `{id}`: {err}"));
            values.push(value);
        }
        values
    }

    /// Checks that `f` fails when there is no tenant: outside any tenant scope, and inside an
    /// explicit central scope.
    ///
    /// Code that succeeds here reached data without a tenant, typically through a default or
    /// central database.
    ///
    /// # Panics
    ///
    /// If `f` returns `Ok` in either case.
    pub async fn assert_fails_without_tenant<F, Fut, V, E>(&self, f: F)
    where
        F: Fn() -> Fut,
        Fut: Future<Output = Result<V, E>>,
        V: fmt::Debug,
    {
        if let Ok(value) = f().await {
            panic!("ISOLATION LEAK: succeeded outside any tenant scope, returning {value:?}");
        }
        if let Ok(value) = self.tenancy.central(f()).await {
            panic!("ISOLATION LEAK: succeeded in the central scope, returning {value:?}");
        }
    }

    /// Checks that concurrent tasks of different tenants never see each other's connections.
    ///
    /// Starts `tasks_per_tenant` tasks for every tenant, all at once. Each task checks, before and
    /// after running `f` and in a child task started with [`tenantry::spawn`], that:
    ///
    /// - `tenantry::current()` is its own tenant;
    /// - a connection from [`TenantDb`] is bound to its own tenant (the same database,
    ///   `search_path` and row-level setting as when the tenant runs alone), through a
    ///   transaction and, unless the isolation is transaction-only, through the bare pool that an
    ///   ORM would use.
    ///
    /// In the shared modes (schema and row-level) it also runs tasks *without* a tenant on the
    /// shared pool, as code that kept a pool beyond its tenant scope would: their connections
    /// must carry no tenant at all.
    ///
    /// `f` is your code, run inside the tenant's scope; use `|_| async { Ok::<_, E>(()) }` to
    /// check the plumbing alone.
    ///
    /// # Panics
    ///
    /// On any crosstalk, or if `f` returns an error.
    pub async fn assert_no_crosstalk<F, Fut, E>(&self, tasks_per_tenant: usize, f: F)
    where
        F: Fn(TenantId) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<(), E>> + Send + 'static,
        E: fmt::Display + Send + 'static,
    {
        // What each tenant's connections look like when it runs alone.
        let mut expected = Vec::with_capacity(self.tenants.len());
        for n in 0..self.tenants.len() {
            let print = self
                .run_as(n, fingerprint::<DB>())
                .await
                .unwrap_or_else(|err| panic!("{err}"));
            expected.push(print);
        }
        for (a, print) in expected.iter().enumerate() {
            if let Some(b) = expected[..a].iter().position(|other| other == print) {
                panic!(
                    "ISOLATION LEAK: tenants `{}` and `{}` get identical connections ({print})",
                    self.tenants[b].id(),
                    self.tenants[a].id()
                );
            }
        }

        // The shared pool, as code that keeps it beyond its scope would hold it.
        let escaped = match self.isolation {
            Isolation::Database(_) => None,
            _ => {
                self.run_as(0, async {
                    TenantDb::<DB>::current().ok()?.pool().await.ok()
                })
                .await
            }
        };
        let ids: Arc<Vec<TenantId>> =
            Arc::new(self.tenants.iter().map(|t| t.id().clone()).collect());

        let f = Arc::new(f);
        let mut handles = Vec::new();
        for round in 0..tasks_per_tenant {
            if let Some(pool) = &escaped {
                let (pool, ids) = (pool.clone(), Arc::clone(&ids));
                handles.push(tokio::spawn(
                    async move { check_tenantless(&pool, &ids).await },
                ));
            }
            for (n, tenant) in self.tenants.iter().enumerate() {
                let (tenancy, tenant, f) = (self.tenancy.clone(), tenant.clone(), Arc::clone(&f));
                let expected = expected[n].clone();
                handles.push(tokio::spawn(async move {
                    let id = tenant.id().clone();
                    tenancy
                        .run(tenant, async move {
                            check::<DB>(&id, &expected, "before `f`").await?;
                            // Interleave with the other tasks.
                            if round % 2 == 0 {
                                tokio::task::yield_now().await;
                            }
                            f(id.clone())
                                .await
                                .map_err(|err| format!("`f` failed as tenant `{id}`: {err}"))?;
                            check::<DB>(&id, &expected, "after `f`").await?;
                            let (child_id, child_expected) = (id.clone(), expected.clone());
                            tenantry::spawn(async move {
                                check::<DB>(&child_id, &child_expected, "in a spawned task").await
                            })
                            .await
                            .map_err(|err| format!("a spawned task of `{id}` failed: {err}"))?
                        })
                        .await
                        .map_err(|err| format!("initializing tenancy failed: {err}"))?
                }));
            }
        }
        let failures: Vec<String> = join_all(handles)
            .await
            .into_iter()
            .filter_map(|joined| match joined {
                Ok(Ok(())) => None,
                Ok(Err(msg)) => Some(msg),
                Err(err) => Some(format!("a task panicked: {err}")),
            })
            .collect();
        if let Some(first) = failures.first() {
            panic!("{} of the tasks failed; the first: {first}", failures.len());
        }
    }

    /// Removes the tenants' databases or schemas. Row-level tenants leave their rows behind; their
    /// ids are unique to this run.
    ///
    /// # Errors
    ///
    /// If removing a tenant fails. The others are still removed.
    pub async fn cleanup(self) -> tenantry_sqlx::Result<()> {
        let Self {
            tenancy,
            isolation,
            tenants,
        } = self;
        drop(tenancy);
        let mut first_error = None;
        for tenant in &tenants {
            if let Err(err) = isolation.deprovision(tenant).await {
                first_error.get_or_insert(err);
            }
        }
        first_error.map_or(Ok(()), Err)
    }
}

/// The current task must be `id`, on connections that look like `expected`.
async fn check<DB: Backend>(id: &TenantId, expected: &str, when: &str) -> Result<(), String> {
    let current =
        tenantry::current().map_err(|err| format!("{when}, `{id}` lost its tenant: {err}"))?;
    if current.id() != id {
        return Err(format!(
            "ISOLATION LEAK: {when}, a task of `{id}` runs as `{}`",
            current.id()
        ));
    }
    let print = fingerprint::<DB>().await?;
    if print != expected {
        return Err(format!(
            "ISOLATION LEAK: {when}, a task of `{id}` got a connection bound to {print} \
             instead of {expected}"
        ));
    }
    Ok(())
}

/// Outside any tenant scope, a shared pool must hand out connections bound to no tenant.
async fn check_tenantless<DB: Backend>(
    pool: &sqlx::Pool<DB>,
    ids: &[TenantId],
) -> Result<(), String> {
    let mut conn = pool.acquire().await.map_err(|err| err.to_string())?;
    let print = DB::fingerprint(&mut conn)
        .await
        .map_err(|err| err.to_string())?;
    match ids.iter().find(|id| print.contains(id.as_str())) {
        Some(id) => Err(format!(
            "ISOLATION LEAK: a task without a tenant got a connection bound to `{id}` ({print})"
        )),
        None => Ok(()),
    }
}

/// What a connection is bound to: its database and, on PostgreSQL, its `search_path` and
/// row-level setting. Checked through a transaction and, where allowed, through the bare pool
/// too; both must agree.
async fn fingerprint<DB: Backend>() -> Result<String, String> {
    let db = TenantDb::<DB>::current().map_err(|err| format!("no TenantDb: {err}"))?;
    let mut tx = db.begin().await.map_err(|err| err.to_string())?;
    let print = DB::fingerprint(&mut tx)
        .await
        .map_err(|err| err.to_string())?;
    tx.rollback().await.map_err(|err| err.to_string())?;

    match db.pool().await {
        Ok(pool) => {
            let mut conn = pool.acquire().await.map_err(|err| err.to_string())?;
            let bare = DB::fingerprint(&mut conn)
                .await
                .map_err(|err| err.to_string())?;
            if bare != print {
                return Err(format!(
                    "ISOLATION LEAK: the bare pool is bound to {bare}, a transaction to {print}"
                ));
            }
        }
        Err(tenantry_sqlx::Error::TransactionRequired) => {}
        Err(err) => return Err(err.to_string()),
    }
    Ok(print)
}

/// A short id, unique enough across test processes running at the same time.
fn unique_run_id() -> String {
    static COUNTER: AtomicU64 = AtomicU64::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_nanos());
    let mixed = (nanos as u64)
        ^ (u64::from(std::process::id()) << 32)
        ^ COUNTER
            .fetch_add(1, Ordering::Relaxed)
            .wrapping_mul(0x9E37_79B9_7F4A_7C15);
    format!("{:08x}", mixed & 0xFFFF_FFFF)
}
