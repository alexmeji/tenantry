//! [`TenantPools`]: one connection pool per tenant database, under a global connection budget.

use std::collections::HashMap;
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

use sqlx::Pool;
use sqlx::migrate::Migrator;
use sqlx::pool::PoolOptions;
use tenantry::database::{TenantWithDatabase, validate_prefix};
use tokio::sync::{Notify, OnceCell, OwnedSemaphorePermit, Semaphore};

use crate::backend::Backend;
use crate::error::{Error, Result};

/// How long to wait between checks while waiting for a pool to drain.
const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// One connection pool per tenant database, under a global connection budget.
///
/// Cheap to clone: clones share the same pools and budget.
///
/// # The budget
///
/// Database servers limit the number of open connections (`max_connections` on PostgreSQL and
/// MySQL). With a database per tenant and a pool per database, the sum of every pool's connections must stay under that
/// limit, and idle connections count just as much as busy ones.
///
/// Each tenant pool therefore **reserves** `per_tenant_max_connections` units of a global budget
/// *before* it is created, and gives them back only once the pool has been closed and its
/// connections are gone. The number of connections this process can have open to tenant
/// databases never exceeds `global_max_connections`: a guarantee, not an estimate.
///
/// # Eviction
///
/// When the budget is full, the least recently used pool that nobody is using is closed to make
/// room. "Nobody is using" is decided by reference counting: every user of a pool holds a
/// [`PoolLease`] (a clone of an `Arc`), and a pool whose only reference is the cache's own can be
/// evicted. Requests, spawned tasks and jobs that hold a lease keep their pool alive with no
/// manual bookkeeping, and the lease is released when they drop it, even on panic.
///
/// If every pool is in use, a new tenant waits up to the acquire timeout and then gets
/// [`Error::Exhausted`](crate::Error::Exhausted): explicit back-pressure rather than an unbounded
/// number of connections.
///
/// The acquire timeout bounds the whole wait of a lease (for another task's build of the same
/// pool, for budget, for a build slot, and for connecting), not each step.
///
/// # How many tenants can be active at once
///
/// At most `global_max_connections / per_tenant_max_connections` tenant pools are leased at the
/// same time: 20 with the defaults (100 / 5). How long a lease lasts decides what that means:
///
/// - **By default, a lease lasts as long as the `TenantDb`** (usually the whole request,
///   including a streamed response), whether or not it is running a query. So at most 20 tenants
///   can have requests in flight; a request for another tenant waits and then gets `Exhausted`,
///   even if every connection is idle.
/// - **With [`lease_per_connection`](TenantPoolsBuilder::lease_per_connection)**, a lease lasts
///   only while a connection or transaction from `TenantDb::acquire` or `begin` is out. The limit
///   becomes 20 tenants *running queries* at once, and any number can have requests in flight.
///   Pools that aren't in use can be evicted between two queries of one request, so with many
///   more active tenants than fit, pools are rebuilt more often.
///
/// Either way, size the two numbers for the number of tenants you expect to serve concurrently,
/// not the number you have. Lower `per_tenant_max_connections` raises the ceiling (a request
/// rarely needs more than one or two connections). Behind a connection pooler such as PgBouncer,
/// the budget can be much larger than the server's `max_connections`. When more tenants are
/// active than fit, pools are evicted and rebuilt, which costs a connect each time.
///
/// ```no_run
/// # async fn example() -> Result<(), tenantry_sqlx::Error> {
/// use std::time::Duration;
/// use tenantry_sqlx::TenantPools;
///
/// let pools = TenantPools::builder()
///     .admin_url("postgres://admin:secret@db.internal/postgres")
///     .database_prefix("tenant_")
///     .global_max_connections(300)
///     .per_tenant_max_connections(4)
///     .build()?;
/// # Ok(()) }
/// ```
///
/// Generic over the database engine; use it through `tenantry_sqlx::TenantPools` (PostgreSQL),
/// `tenantry_sqlx::mysql::TenantPools` or `tenantry_sqlx::sqlite::TenantPools`.
pub struct TenantPools<DB: Backend> {
    inner: Arc<Inner<DB>>,
}

impl<DB: Backend> Clone for TenantPools<DB> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

/// Keeps a database in the draining set while it is alive.
struct DrainingGuard<'a, DB: Backend> {
    inner: &'a Inner<DB>,
    database: &'a str,
}

impl<'a, DB: Backend> DrainingGuard<'a, DB> {
    fn new(inner: &'a Inner<DB>, database: &'a str) -> Self {
        *inner
            .lock()
            .draining
            .entry(database.to_owned())
            .or_insert(0) += 1;
        Self { inner, database }
    }
}

impl<DB: Backend> Drop for DrainingGuard<'_, DB> {
    fn drop(&mut self) {
        let mut cache = self.inner.lock();
        // Counted, so of two concurrent drops the first to finish doesn't reopen the database
        // while the other is still dropping it.
        if let Some(count) = cache.draining.get_mut(self.database) {
            *count -= 1;
            if *count == 0 {
                cache.draining.remove(self.database);
            }
        }
    }
}

struct Inner<DB: Backend> {
    config: Config,
    server: DB::Server,
    budget: Arc<Semaphore>,
    builds: Semaphore,
    cache: Mutex<Cache<DB>>,
    epoch: Instant,
    reaper_started: AtomicBool,
    pool_builds: AtomicU64,
    evictions: AtomicU64,
    /// Signalled whenever a lease ends, so a pool may have become evictable.
    released: Arc<Notify>,
    /// Set once `Backend::check_server` passed.
    server_checked: OnceCell<()>,
}

#[derive(Debug, Clone)]
struct Config {
    prefix: String,
    global_max: u32,
    per_tenant: u32,
    idle_timeout: Option<Duration>,
    pool_idle_ttl: Duration,
    acquire_timeout: Duration,
    drain_timeout: Duration,
    verify_database: bool,
    lease_per_connection: bool,
}

struct Cache<DB: Backend> {
    slots: HashMap<String, Arc<Slot<DB>>>,
    /// Databases being dropped, with how many drops of each are in flight.
    draining: HashMap<String, usize>,
}

impl<DB: Backend> Default for Cache<DB> {
    fn default() -> Self {
        Self {
            slots: HashMap::new(),
            draining: HashMap::new(),
        }
    }
}

/// A cache entry. The pool is built at most once (single-flight), by whoever leases it first.
struct Slot<DB: Backend> {
    database: String,
    /// Milliseconds since `Inner::epoch`, for LRU ordering.
    last_used: AtomicU64,
    built: OnceCell<Built<DB>>,
    /// `Inner::released`, to wake budget waiters when a lease ends.
    released: Arc<Notify>,
}

struct Built<DB: Backend> {
    pool: Pool<DB>,
    /// The slice of the global budget this pool holds. Returned when `Built` is dropped, which
    /// only happens after the pool is closed.
    _reservation: OwnedSemaphorePermit,
}

impl<DB: Backend> TenantPools<DB> {
    /// Starts configuring a `TenantPools`.
    #[must_use]
    pub fn builder() -> TenantPoolsBuilder<DB> {
        TenantPoolsBuilder::default()
    }

    /// The database name of `tenant`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidName`] if the name would be invalid or too long.
    pub fn database_name<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<String> {
        Ok(tenantry::database::object_name(
            &self.inner.config.prefix,
            tenant.id(),
            &tenant.database(),
        )?)
    }

    /// Leases the pool of `tenant`'s database, building it if needed.
    ///
    /// Application code rarely calls this: [`TenantDb::current`](crate::TenantDb::current) leases
    /// the current tenant's pool for you.
    ///
    /// # Errors
    ///
    /// [`Error::Exhausted`] if the budget stays full, [`Error::Draining`] if the database is being
    /// dropped, and connection errors.
    pub async fn lease<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<PoolLease<DB>> {
        self.lease_database(&self.database_name(tenant)?).await
    }

    /// Whether `TenantDb` leases per connection (see `lease_per_connection`).
    pub(crate) fn leases_per_connection(&self) -> bool {
        self.inner.config.lease_per_connection
    }

    pub(crate) async fn lease_database(&self, database: &str) -> Result<PoolLease<DB>> {
        self.start_reaper();
        let slot = {
            let mut cache = self.inner.lock();
            if cache.draining.contains_key(database) {
                return Err(Error::Draining);
            }
            Arc::clone(cache.slots.entry(database.to_owned()).or_insert_with(|| {
                Arc::new(Slot {
                    database: database.to_owned(),
                    last_used: AtomicU64::new(0),
                    built: OnceCell::new(),
                    released: Arc::clone(&self.inner.released),
                })
            }))
        };
        // One deadline for everything a lease may wait on: another task's build of this pool,
        // budget, a build slot, connecting. Without it each waiter could spend a full timeout on
        // every step, and waiters on a failing build would retry it one after another.
        let deadline = tokio::time::Instant::now() + self.inner.config.acquire_timeout;
        // Concurrent first leases of the same database all wait on this one build.
        let built = match tokio::time::timeout_at(
            deadline,
            slot.built
                .get_or_try_init(|| self.inner.build(&slot.database, deadline)),
        )
        .await
        {
            Ok(built) => built?,
            Err(_elapsed) => {
                tracing::warn!(database, "tenant pool not ready within the acquire timeout");
                crate::metrics::count(crate::metrics::BUDGET_EXHAUSTED);
                return Err(Error::Exhausted);
            }
        };
        let pool = built.pool.clone();
        let lease = PoolLease {
            slot,
            pool,
            epoch: self.inner.epoch,
        };
        lease.touch();
        Ok(lease)
    }

    /// Creates the database of `tenant`: `CREATE DATABASE` (from the template database, if one is
    /// configured), or a new file with SQLite.
    ///
    /// # Errors
    ///
    /// [`Error::AlreadyExists`] if it already exists, and database errors.
    pub async fn create_database<T: TenantWithDatabase + ?Sized>(
        &self,
        tenant: &T,
    ) -> Result<String> {
        let name = self.database_name(tenant)?;
        self.inner.create_database(&name).await?;
        Ok(name)
    }

    /// Runs `migrator` on `tenant`'s database and returns the versions it applied.
    ///
    /// sqlx takes a lock while migrating (an advisory lock on PostgreSQL, `GET_LOCK` on MySQL), so
    /// concurrent runs against the same database (for example from several replicas) wait for each
    /// other instead of colliding.
    ///
    /// # Errors
    ///
    /// Migration and connection errors.
    pub async fn migrate<T: TenantWithDatabase + ?Sized>(
        &self,
        tenant: &T,
        migrator: &Migrator,
    ) -> Result<Vec<i64>> {
        self.migrate_database(&self.database_name(tenant)?, migrator)
            .await
    }

    pub(crate) async fn migrate_database(
        &self,
        database: &str,
        migrator: &Migrator,
    ) -> Result<Vec<i64>> {
        let lease = self.lease_database(database).await?;
        crate::backend::migrate(lease.pool(), migrator).await
    }

    /// Drops `tenant`'s database (`DROP DATABASE`, or deletes the file with SQLite).
    ///
    /// New leases for the database are refused from the start. Its pool is drained: this waits
    /// (up to the drain timeout) for every lease to be released, then closes the pool, then drops
    /// the database.
    ///
    /// This destroys data. Call it explicitly; nothing in `tenantry-sqlx` drops a database unless
    /// you opted in.
    ///
    /// # Errors
    ///
    /// [`Error::Busy`] if the pool stays in use for the whole drain timeout, and database errors.
    pub async fn drop_database<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<()> {
        self.drop_database_named(&self.database_name(tenant)?).await
    }

    pub(crate) async fn drop_database_named(&self, database: &str) -> Result<()> {
        // Marks the database as draining until this future completes *or is dropped*: a caller
        // that gives up must not leave the tenant refused forever.
        let _draining = DrainingGuard::new(&self.inner, database);
        async {
            self.inner.drain(database).await?;
            DB::drop_database(&self.inner.server, database).await?;
            tracing::info!(
                database,
                backend = <DB as sqlx::Database>::NAME,
                "tenant database dropped"
            );
            Ok(())
        }
        .await
    }

    /// Closes pools that have been unused for longer than the pool idle TTL.
    ///
    /// A background task does this periodically (started on the first lease); call it directly
    /// if you need it sooner.
    pub async fn reap_idle(&self) {
        self.inner.reap_idle().await;
    }

    /// A snapshot of the pools and the budget.
    #[must_use]
    pub fn stats(&self) -> PoolStats {
        let live_pools = self
            .inner
            .lock()
            .slots
            .values()
            .filter(|s| s.built.initialized())
            .count();
        let available = u32::try_from(self.inner.budget.available_permits()).unwrap_or(u32::MAX);
        PoolStats {
            live_pools,
            budget: self.inner.config.global_max,
            reserved: self.inner.config.global_max.saturating_sub(available),
            pool_builds: self.inner.pool_builds.load(Ordering::Relaxed),
            evictions: self.inner.evictions.load(Ordering::Relaxed),
        }
    }

    /// Checks the budget against the server's connection limit.
    ///
    /// With `replicas` processes using the same configuration, the worst case is
    /// `replicas × (global_max_connections + admin connections)`. Call this at startup.
    ///
    /// # Errors
    ///
    /// [`Error::BudgetTooLarge`] if the worst case exceeds what the server allows for
    /// non-superusers, [`Error::Unsupported`] with SQLite (which has no server), and database
    /// errors.
    pub async fn verify(&self, replicas: u32) -> Result<BudgetReport> {
        let Some((server_max, available)) = DB::connection_limit(&self.inner.server).await? else {
            return Err(Error::Unsupported(
                "a connection budget check without a server",
            ));
        };
        let required =
            replicas.saturating_mul(self.inner.config.global_max + DB::ADMIN_CONNECTIONS);
        let report = BudgetReport {
            server_max_connections: server_max,
            available,
            required,
        };
        if required > available {
            return Err(Error::BudgetTooLarge {
                required,
                available,
            });
        }
        Ok(report)
    }

    fn start_reaper(&self) {
        if self.inner.reaper_started.swap(true, Ordering::Relaxed) {
            return;
        }
        let Ok(handle) = tokio::runtime::Handle::try_current() else {
            self.inner.reaper_started.store(false, Ordering::Relaxed);
            return;
        };
        // A `Weak` pointer, so the reaper doesn't keep the pools alive: when the last
        // `TenantPools` is dropped, `upgrade` fails and the task ends.
        let weak: Weak<Inner<DB>> = Arc::downgrade(&self.inner);
        let period = (self.inner.config.pool_idle_ttl / 2)
            .clamp(Duration::from_secs(1), Duration::from_secs(30));
        handle.spawn(async move {
            let mut ticker = tokio::time::interval(period);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                ticker.tick().await;
                let Some(inner) = weak.upgrade() else { return };
                inner.reap_idle().await;
            }
        });
    }
}

impl<DB: Backend> Inner<DB> {
    fn lock(&self) -> std::sync::MutexGuard<'_, Cache<DB>> {
        // Every critical section is a few map operations that can't panic halfway, so a poisoned
        // lock still holds consistent data.
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    async fn build(&self, database: &str, deadline: tokio::time::Instant) -> Result<Built<DB>> {
        // Budget first: a build slot is only taken by a build that can proceed, so builds waiting
        // for budget don't keep others (that could evict and go ahead) from building.
        self.server_checked
            .get_or_try_init(|| DB::check_server(&self.server))
            .await?;
        let started = std::time::Instant::now();
        let reservation = self.reserve(deadline).await?;
        self.publish_budget();
        let _build_permit = tokio::time::timeout_at(deadline, self.builds.acquire())
            .await
            .map_err(|_| Error::Exhausted)?
            .map_err(|_| Error::Config("pool build limiter closed"))?;

        let mut options = PoolOptions::<DB>::new()
            .max_connections(self.config.per_tenant)
            .min_connections(0)
            .acquire_timeout(self.config.acquire_timeout)
            .idle_timeout(self.config.idle_timeout);

        if self.config.verify_database {
            let expected: Arc<str> = Arc::from(DB::expected_database(&self.server, database));
            options = options.after_connect(move |conn, _meta| {
                let expected = Arc::clone(&expected);
                Box::pin(async move {
                    let actual = DB::current_database(conn)
                        .await
                        .map_err(|err| sqlx::Error::Configuration(err.into()))?;
                    if actual != *expected {
                        tracing::error!(expected = %expected, actual = %actual, "tenant connection opened on the wrong database");
                        return Err(sqlx::Error::Configuration(
                            Error::WrongDatabase {
                                expected: expected.to_string(),
                                actual,
                            }
                            .into(),
                        ));
                    }
                    Ok(())
                })
            });
        }

        // `connect_with` opens one connection right away, so a missing database or bad
        // credentials fail here, and the reservation is returned when `reservation` drops.
        let pool = options
            .connect_with(DB::tenant_options(&self.server, database))
            .await?;
        self.pool_builds.fetch_add(1, Ordering::Relaxed);
        crate::metrics::count(crate::metrics::POOL_BUILDS);
        crate::metrics::seconds(crate::metrics::POOL_BUILD_SECONDS, started);
        crate::metrics::gauge_add(crate::metrics::POOLS_LIVE, 1.0);
        tracing::debug!(database, "tenant pool built");
        Ok(Built {
            pool,
            _reservation: reservation,
        })
    }

    /// Publishes the unreserved budget.
    fn publish_budget(&self) {
        #[allow(clippy::cast_precision_loss)]
        crate::metrics::gauge_set(
            crate::metrics::BUDGET_AVAILABLE,
            self.budget.available_permits() as f64,
        );
    }

    /// Reserves one pool's worth of the budget, evicting idle pools if needed.
    async fn reserve(&self, deadline: tokio::time::Instant) -> Result<OwnedSemaphorePermit> {
        let n = self.config.per_tenant;
        loop {
            // Registered before looking for an idle pool, so a lease ending in between still
            // wakes us.
            let released = self.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();

            if let Ok(permit) = Arc::clone(&self.budget).try_acquire_many_owned(n) {
                return Ok(permit);
            }
            if let Some(slot) = self.take_idle(None) {
                // Closing runs on its own: the budget comes back when it finishes.
                self.close(slot);
                continue;
            }
            // Wait for budget to come back, or for a lease to end (its pool may now be
            // evictable), until the deadline.
            tokio::select! {
                permit = Arc::clone(&self.budget).acquire_many_owned(n) => {
                    if let Ok(permit) = permit {
                        return Ok(permit);
                    }
                }
                () = &mut released => {}
                () = tokio::time::sleep_until(deadline) => {
                    tracing::warn!(
                        budget = self.config.global_max,
                        "connection budget exhausted"
                    );
                    crate::metrics::count(crate::metrics::BUDGET_EXHAUSTED);
                    return Err(Error::Exhausted);
                }
            }
        }
    }

    /// Removes and returns the least recently used slot nobody holds a lease on, optionally only
    /// if it was last used before `cutoff_ms`.
    fn take_idle(&self, cutoff_ms: Option<u64>) -> Option<Arc<Slot<DB>>> {
        let mut cache = self.lock();
        // A strong count of 1 means the cache's own reference is the only one. Leases are only
        // created from the cache under this lock, or cloned from an existing lease (which would
        // make the count at least 2), so the check can't race with a new lease.
        let database = cache
            .slots
            .values()
            .filter(|s| Arc::strong_count(s) == 1)
            .filter(|s| cutoff_ms.is_none_or(|cutoff| s.last_used.load(Ordering::Relaxed) < cutoff))
            .min_by_key(|s| s.last_used.load(Ordering::Relaxed))
            .map(|s| s.database.clone())?;
        cache.slots.remove(&database)
    }

    /// Closes an evicted slot's pool in the background, and releases its budget once every
    /// connection is closed.
    ///
    /// In the background because closing waits for checked-out connections: code that kept a
    /// clone of the pool beyond its lease would otherwise hang whoever is evicting. The budget
    /// stays held until the connections are really gone, so the server limit still holds.
    fn close(&self, slot: Arc<Slot<DB>>) -> Option<tokio::task::JoinHandle<()>> {
        // The slot is out of the cache and had no leases, so this is the last reference.
        let Ok(slot) = Arc::try_unwrap(slot) else {
            tracing::error!("evicted tenant pool is still referenced; leaving it to close on drop");
            return None;
        };
        let built = slot.built.into_inner()?;
        self.evictions.fetch_add(1, Ordering::Relaxed);
        crate::metrics::count(crate::metrics::POOL_EVICTIONS);
        let database = slot.database;
        let budget = Arc::clone(&self.budget);
        Some(tokio::spawn(async move {
            // Bind the whole `Built`: the block would otherwise capture only `built.pool`, and
            // the reservation would be returned before the pool is closed.
            let built = built;
            built.pool.close().await;
            tracing::debug!(database, "tenant pool closed");
            // `built` drops here, returning its reservation to the budget.
            drop(built);
            crate::metrics::gauge_add(crate::metrics::POOLS_LIVE, -1.0);
            #[allow(clippy::cast_precision_loss)]
            crate::metrics::gauge_set(
                crate::metrics::BUDGET_AVAILABLE,
                budget.available_permits() as f64,
            );
        }))
    }

    async fn reap_idle(&self) {
        let ttl = u64::try_from(self.config.pool_idle_ttl.as_millis()).unwrap_or(u64::MAX);
        let cutoff = self.now_ms().saturating_sub(ttl);
        while let Some(slot) = self.take_idle(Some(cutoff)) {
            self.close(slot);
        }
    }

    /// Waits until `database`'s pool has no leases, then closes it.
    async fn drain(&self, database: &str) -> Result<()> {
        let deadline = Instant::now() + self.config.drain_timeout;
        loop {
            let taken = {
                let mut cache = self.lock();
                match cache.slots.get(database) {
                    None => return Ok(()),
                    Some(slot) if Arc::strong_count(slot) == 1 => cache.slots.remove(database),
                    Some(_) => None,
                }
            };
            if let Some(slot) = taken {
                // The database is about to be dropped: wait for the pool to really close.
                if let Some(closing) = self.close(slot) {
                    let left = deadline.saturating_duration_since(Instant::now());
                    match tokio::time::timeout(left, closing).await {
                        Ok(_) => {}
                        Err(_) => return Err(Error::Busy),
                    }
                }
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Busy);
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn create_database(&self, database: &str) -> Result<()> {
        DB::create_database(&self.server, database).await?;
        tracing::info!(
            database,
            backend = <DB as sqlx::Database>::NAME,
            "tenant database created"
        );
        Ok(())
    }
}

impl<DB: Backend> fmt::Debug for TenantPools<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantPools")
            .field("backend", &<DB as sqlx::Database>::NAME)
            .field("config", &self.inner.config)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

/// A lease on a tenant's connection pool. While any lease exists, the pool can't be evicted.
///
/// Dereferences to the sqlx [`Pool`], so it works anywhere sqlx takes a pool:
/// `query.fetch_all(lease.pool())`.
///
/// Don't keep a clone of the inner pool beyond the lease: once the lease is gone the pool may be
/// closed, and queries on it fail.
pub struct PoolLease<DB: Backend> {
    slot: Arc<Slot<DB>>,
    pool: Pool<DB>,
    epoch: Instant,
}

impl<DB: Backend> Clone for PoolLease<DB> {
    fn clone(&self) -> Self {
        Self {
            slot: Arc::clone(&self.slot),
            pool: self.pool.clone(),
            epoch: self.epoch,
        }
    }
}

impl<DB: Backend> PoolLease<DB> {
    /// The pool.
    #[must_use]
    pub fn pool(&self) -> &Pool<DB> {
        &self.pool
    }

    /// The database this pool connects to.
    #[must_use]
    pub fn database(&self) -> &str {
        &self.slot.database
    }

    fn touch(&self) {
        let now = u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.slot.last_used.fetch_max(now, Ordering::Relaxed);
    }
}

impl<DB: Backend> std::ops::Deref for PoolLease<DB> {
    type Target = Pool<DB>;

    fn deref(&self) -> &Pool<DB> {
        &self.pool
    }
}

impl<DB: Backend> Drop for PoolLease<DB> {
    fn drop(&mut self) {
        // Recency is "last released", so a pool used by a long request isn't the first evicted
        // right after.
        self.touch();
        // Someone waiting for budget may now be able to evict this pool.
        self.slot.released.notify_waiters();
    }
}

impl<DB: Backend> fmt::Debug for PoolLease<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PoolLease")
            .field("database", &self.slot.database)
            .finish()
    }
}

/// A snapshot of [`TenantPools`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct PoolStats {
    /// Tenant pools currently open.
    pub live_pools: usize,
    /// The global connection budget.
    pub budget: u32,
    /// Budget units reserved by open pools (and by pools being built).
    pub reserved: u32,
    /// Pools built since startup.
    pub pool_builds: u64,
    /// Pools closed to free budget or because they were idle, since startup.
    pub evictions: u64,
}

/// The result of [`TenantPools::verify`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct BudgetReport {
    /// The server's `max_connections`.
    pub server_max_connections: u32,
    /// `max_connections` minus the connections reserved for superusers (on PostgreSQL).
    pub available: u32,
    /// The worst case for the given number of replicas.
    pub required: u32,
}

/// Configures [`TenantPools`]. Created by [`TenantPools::builder`].
///
/// Where tenant databases live is set with engine-specific methods: `admin_url` for PostgreSQL
/// and MySQL, `directory` for SQLite.
pub struct TenantPoolsBuilder<DB: Backend> {
    pub(crate) server: DB::ServerConfig,
    config: Config,
    max_concurrent_builds: usize,
}

impl<DB: Backend> fmt::Debug for TenantPoolsBuilder<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantPoolsBuilder")
            .field("backend", &<DB as sqlx::Database>::NAME)
            .field("server", &self.server)
            .field("config", &self.config)
            .finish_non_exhaustive()
    }
}

impl<DB: Backend> Default for TenantPoolsBuilder<DB> {
    fn default() -> Self {
        Self {
            server: DB::ServerConfig::default(),
            config: Config {
                prefix: String::from("tenant_"),
                global_max: 100,
                per_tenant: 5,
                idle_timeout: Some(Duration::from_secs(60)),
                pool_idle_ttl: Duration::from_secs(300),
                acquire_timeout: Duration::from_secs(5),
                drain_timeout: Duration::from_secs(10),
                verify_database: true,
                lease_per_connection: false,
            },
            max_concurrent_builds: 8,
        }
    }
}

impl<DB: Backend> TenantPoolsBuilder<DB> {
    /// The prefix of tenant database names (default `tenant_`). Must match `[a-z_][a-z0-9_]*`.
    #[must_use]
    pub fn database_prefix(mut self, prefix: &str) -> Self {
        prefix.clone_into(&mut self.config.prefix);
        self
    }

    /// The most connections this process opens to tenant databases, across all tenants
    /// (default 100).
    #[must_use]
    pub fn global_max_connections(mut self, max: u32) -> Self {
        self.config.global_max = max;
        self
    }

    /// The most connections one tenant's pool opens (default 5). The number of pools open at
    /// once is `global_max_connections / per_tenant_max_connections`.
    #[must_use]
    pub fn per_tenant_max_connections(mut self, max: u32) -> Self {
        self.config.per_tenant = max;
        self
    }

    /// How long a connection may sit idle in a tenant pool before it is closed (default 60s).
    #[must_use]
    pub fn idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.idle_timeout = timeout.into();
        self
    }

    /// How long a whole tenant pool may go unused before it is closed and its budget returned
    /// (default 5 minutes).
    #[must_use]
    pub fn pool_idle_ttl(mut self, ttl: Duration) -> Self {
        self.config.pool_idle_ttl = ttl;
        self
    }

    /// How long to wait for a connection, or for budget to build a pool, before failing
    /// (default 5s).
    #[must_use]
    pub fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.config.acquire_timeout = timeout;
        self
    }

    /// How long [`TenantPools::drop_database`] waits for a pool to stop being used (default 10s).
    #[must_use]
    pub fn drain_timeout(mut self, timeout: Duration) -> Self {
        self.config.drain_timeout = timeout;
        self
    }

    /// The most pools built at the same time (default 8). Protects the server from a reconnect
    /// storm after a deploy, when every tenant's first request arrives at once.
    #[must_use]
    pub fn max_concurrent_pool_builds(mut self, max: usize) -> Self {
        self.max_concurrent_builds = max;
        self
    }

    /// Whether every new tenant connection checks which database it opened against the tenant's
    /// (default `true`). It costs one round-trip per connection opened, not per query.
    #[must_use]
    pub fn verify_database(mut self, verify: bool) -> Self {
        self.config.verify_database = verify;
        self
    }

    /// Leases a tenant's pool for each connection or transaction instead of for the whole
    /// `TenantDb` (default off). See "How many tenants can be active at once" on [`TenantPools`].
    ///
    /// `TenantDb::pool` still leases for the whole `TenantDb`: the pool it hands out must not be
    /// closed while code holds it.
    #[must_use]
    pub fn lease_per_connection(mut self) -> Self {
        self.config.lease_per_connection = true;
        self
    }

    /// Builds the pools. No connection is opened yet.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for missing or inconsistent settings, [`Error::InvalidName`] for
    /// a bad prefix or template name, and [`Error::Sqlx`] for an unparsable admin URL.
    pub fn build(self) -> Result<TenantPools<DB>> {
        let config = self.config;
        validate_prefix(&config.prefix)?;
        if config.per_tenant == 0 || config.global_max == 0 {
            return Err(Error::Config("connection limits must be at least 1"));
        }
        if config.per_tenant > config.global_max {
            return Err(Error::Config(
                "per_tenant_max_connections exceeds global_max_connections",
            ));
        }
        if self.max_concurrent_builds == 0 {
            return Err(Error::Config(
                "max_concurrent_pool_builds must be at least 1",
            ));
        }
        let budget =
            usize::try_from(config.global_max).map_err(|_| Error::Config("budget too large"))?;
        Ok(TenantPools {
            inner: Arc::new(Inner {
                server: DB::server(self.server, config.acquire_timeout)?,
                budget: Arc::new(Semaphore::new(budget)),
                builds: Semaphore::new(self.max_concurrent_builds),
                cache: Mutex::new(Cache::default()),
                epoch: Instant::now(),
                reaper_started: AtomicBool::new(false),
                pool_builds: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
                released: Arc::new(Notify::new()),
                server_checked: OnceCell::new(),
                config,
            }),
        })
    }
}
