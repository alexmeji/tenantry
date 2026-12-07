//! [`TenantPools`]: one connection pool per tenant database, under a global connection budget.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, Weak};
use std::time::{Duration, Instant};

// `AssertSqlSafe` marks SQL built at runtime: here only validated, quoted database names.
use sqlx::AssertSqlSafe;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use tokio::sync::{OnceCell, OwnedSemaphorePermit, Semaphore};

use crate::error::{Error, Result};
use crate::location::{TenantWithDatabase, database_name, quote_ident, validate_prefix};

/// How long to wait between checks while waiting for budget or for a pool to drain.
const POLL_INTERVAL: Duration = Duration::from_millis(25);

/// Connections the admin pool (used for `CREATE DATABASE` / `DROP DATABASE`) may open. They are
/// outside the tenant budget; [`TenantPools::verify`] accounts for them.
const ADMIN_MAX_CONNECTIONS: u32 = 2;

/// One connection pool per tenant database, under a global connection budget.
///
/// Cheap to clone: clones share the same pools and budget.
///
/// # The budget
///
/// PostgreSQL limits the number of open connections (`max_connections`). With a database per
/// tenant and a pool per database, the sum of every pool's connections must stay under that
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
#[derive(Clone)]
pub struct TenantPools {
    inner: Arc<Inner>,
}

struct Inner {
    config: Config,
    admin_options: PgConnectOptions,
    tenant_options: PgConnectOptions,
    admin: OnceCell<PgPool>,
    budget: Arc<Semaphore>,
    builds: Semaphore,
    cache: Mutex<Cache>,
    epoch: Instant,
    reaper_started: AtomicBool,
    pool_builds: AtomicU64,
    evictions: AtomicU64,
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
    template: Option<String>,
}

#[derive(Default)]
struct Cache {
    slots: HashMap<String, Arc<Slot>>,
    draining: HashSet<String>,
}

/// A cache entry. The pool is built at most once (single-flight), by whoever leases it first.
struct Slot {
    database: String,
    /// Milliseconds since `Inner::epoch`, for LRU ordering.
    last_used: AtomicU64,
    built: OnceCell<Built>,
}

struct Built {
    pool: PgPool,
    /// The slice of the global budget this pool holds. Returned when `Built` is dropped, which
    /// only happens after the pool is closed.
    _reservation: OwnedSemaphorePermit,
}

impl TenantPools {
    /// Starts configuring a `TenantPools`.
    #[must_use]
    pub fn builder() -> TenantPoolsBuilder {
        TenantPoolsBuilder::default()
    }

    /// The database name of `tenant`.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidDatabaseName`] if the name would be invalid or too long.
    pub fn database_name<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<String> {
        database_name(&self.inner.config.prefix, tenant.id(), &tenant.database())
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
    pub async fn lease<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<PoolLease> {
        self.lease_database(&self.database_name(tenant)?).await
    }

    pub(crate) async fn lease_database(&self, database: &str) -> Result<PoolLease> {
        self.start_reaper();
        let slot = {
            let mut cache = self.inner.lock();
            if cache.draining.contains(database) {
                return Err(Error::Draining);
            }
            Arc::clone(cache.slots.entry(database.to_owned()).or_insert_with(|| {
                Arc::new(Slot {
                    database: database.to_owned(),
                    last_used: AtomicU64::new(0),
                    built: OnceCell::new(),
                })
            }))
        };
        // Concurrent first leases of the same database all wait on this one build.
        let built = slot
            .built
            .get_or_try_init(|| self.inner.build(&slot.database))
            .await?;
        let pool = built.pool.clone();
        let lease = PoolLease {
            slot,
            pool,
            epoch: self.inner.epoch,
        };
        lease.touch();
        Ok(lease)
    }

    /// Creates the database of `tenant` (`CREATE DATABASE`), from the template database if one is
    /// configured.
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
    /// sqlx takes an advisory lock while migrating, so concurrent runs against the same database
    /// (for example from several replicas) wait for each other instead of colliding.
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
        crate::migrate::run(lease.pool(), migrator).await
    }

    /// Drops `tenant`'s database (`DROP DATABASE … WITH (FORCE)`).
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
        self.inner.lock().draining.insert(database.to_owned());
        let result = async {
            self.inner.drain(database).await?;
            let admin = self.inner.admin().await?;
            sqlx::query(AssertSqlSafe(format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                quote_ident(database)
            )))
            .execute(admin)
            .await?;
            tracing::info!(database, "tenant database dropped");
            Ok(())
        }
        .await;
        self.inner.lock().draining.remove(database);
        result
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

    /// Checks the budget against the server's `max_connections`.
    ///
    /// With `replicas` processes using the same configuration, the worst case is
    /// `replicas × (global_max_connections + admin connections)`. Call this at startup.
    ///
    /// # Errors
    ///
    /// [`Error::BudgetTooLarge`] if the worst case exceeds what the server allows for
    /// non-superusers, and database errors.
    pub async fn verify(&self, replicas: u32) -> Result<BudgetReport> {
        let admin = self.inner.admin().await?;
        let max: String = sqlx::query_scalar("SHOW max_connections")
            .fetch_one(admin)
            .await?;
        let reserved: String = sqlx::query_scalar("SHOW superuser_reserved_connections")
            .fetch_one(admin)
            .await?;
        let parse = |s: String| {
            s.trim()
                .parse::<u32>()
                .map_err(|_| Error::Config("unexpected server setting"))
        };
        let server_max = parse(max)?;
        let available = server_max.saturating_sub(parse(reserved)?);
        let required =
            replicas.saturating_mul(self.inner.config.global_max + ADMIN_MAX_CONNECTIONS);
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
        let weak: Weak<Inner> = Arc::downgrade(&self.inner);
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

impl Inner {
    fn lock(&self) -> std::sync::MutexGuard<'_, Cache> {
        // Every critical section is a few map operations that can't panic halfway, so a poisoned
        // lock still holds consistent data.
        self.cache.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn now_ms(&self) -> u64 {
        u64::try_from(self.epoch.elapsed().as_millis()).unwrap_or(u64::MAX)
    }

    async fn admin(&self) -> Result<&PgPool> {
        self.admin
            .get_or_try_init(|| async {
                PgPoolOptions::new()
                    .max_connections(ADMIN_MAX_CONNECTIONS)
                    .min_connections(0)
                    .acquire_timeout(self.config.acquire_timeout)
                    .idle_timeout(Some(Duration::from_secs(30)))
                    .connect_with(self.admin_options.clone())
                    .await
            })
            .await
            .map_err(Error::from)
    }

    async fn build(&self, database: &str) -> Result<Built> {
        let _build_permit = self
            .builds
            .acquire()
            .await
            .map_err(|_| Error::Config("pool build limiter closed"))?;
        let reservation = self.reserve().await?;

        let mut options = PgPoolOptions::new()
            .max_connections(self.config.per_tenant)
            .min_connections(0)
            .acquire_timeout(self.config.acquire_timeout)
            .idle_timeout(self.config.idle_timeout);

        if self.config.verify_database {
            let expected: Arc<str> = Arc::from(database);
            options = options.after_connect(move |conn, _meta| {
                let expected = Arc::clone(&expected);
                Box::pin(async move {
                    let actual: String = sqlx::query_scalar("SELECT current_database()")
                        .fetch_one(&mut *conn)
                        .await?;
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
            .connect_with(self.tenant_options.clone().database(database))
            .await?;
        self.pool_builds.fetch_add(1, Ordering::Relaxed);
        tracing::debug!(database, "tenant pool built");
        Ok(Built {
            pool,
            _reservation: reservation,
        })
    }

    /// Reserves one pool's worth of the budget, evicting idle pools if needed.
    async fn reserve(&self) -> Result<OwnedSemaphorePermit> {
        let n = self.config.per_tenant;
        let deadline = Instant::now() + self.config.acquire_timeout;
        loop {
            if let Ok(permit) = Arc::clone(&self.budget).try_acquire_many_owned(n) {
                return Ok(permit);
            }
            if let Some(slot) = self.take_idle(None) {
                self.close(slot).await;
                continue;
            }
            let now = Instant::now();
            if now >= deadline {
                tracing::warn!(
                    budget = self.config.global_max,
                    "connection budget exhausted"
                );
                return Err(Error::Exhausted);
            }
            // Wait for budget to come back, but wake up regularly: a pool in use now may become
            // idle (and evictable) before anyone returns budget.
            let wait = (deadline - now).min(POLL_INTERVAL);
            if let Ok(Ok(permit)) =
                tokio::time::timeout(wait, Arc::clone(&self.budget).acquire_many_owned(n)).await
            {
                return Ok(permit);
            }
        }
    }

    /// Removes and returns the least recently used slot nobody holds a lease on, optionally only
    /// if it was last used before `cutoff_ms`.
    fn take_idle(&self, cutoff_ms: Option<u64>) -> Option<Arc<Slot>> {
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

    /// Closes an evicted slot's pool, then releases its budget.
    async fn close(&self, slot: Arc<Slot>) {
        // The slot is out of the cache and had no leases, so this is the last reference.
        let Ok(slot) = Arc::try_unwrap(slot) else {
            tracing::error!("evicted tenant pool is still referenced; leaving it to close on drop");
            return;
        };
        if let Some(built) = slot.built.into_inner() {
            built.pool.close().await;
            self.evictions.fetch_add(1, Ordering::Relaxed);
            tracing::debug!(database = %slot.database, "tenant pool closed");
            // `built` drops here, returning its reservation to the budget.
        }
    }

    async fn reap_idle(&self) {
        let ttl = u64::try_from(self.config.pool_idle_ttl.as_millis()).unwrap_or(u64::MAX);
        let cutoff = self.now_ms().saturating_sub(ttl);
        while let Some(slot) = self.take_idle(Some(cutoff)) {
            self.close(slot).await;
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
                self.close(slot).await;
                return Ok(());
            }
            if Instant::now() >= deadline {
                return Err(Error::Busy);
            }
            tokio::time::sleep(POLL_INTERVAL).await;
        }
    }

    async fn create_database(&self, database: &str) -> Result<()> {
        let admin = self.admin().await?;
        let exists: bool =
            sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
                .bind(database)
                .fetch_one(admin)
                .await?;
        if exists {
            return Err(Error::AlreadyExists(database.to_owned()));
        }
        let mut sql = format!("CREATE DATABASE {}", quote_ident(database));
        if let Some(template) = &self.config.template {
            sql.push_str(" TEMPLATE ");
            sql.push_str(&quote_ident(template));
        }
        sqlx::query(AssertSqlSafe(sql)).execute(admin).await?;
        tracing::info!(database, "tenant database created");
        Ok(())
    }
}

impl fmt::Debug for TenantPools {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantPools")
            .field("config", &self.inner.config)
            .field("stats", &self.stats())
            .finish_non_exhaustive()
    }
}

/// A lease on a tenant's connection pool. While any lease exists, the pool can't be evicted.
///
/// Dereferences to [`PgPool`], so it works anywhere sqlx takes a pool:
/// `query.fetch_all(lease.pool())`.
///
/// Don't keep a clone of the inner `PgPool` beyond the lease: once the lease is gone the pool may
/// be closed, and queries on it fail.
#[derive(Clone)]
pub struct PoolLease {
    slot: Arc<Slot>,
    pool: PgPool,
    epoch: Instant,
}

impl PoolLease {
    /// The pool.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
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

impl std::ops::Deref for PoolLease {
    type Target = PgPool;

    fn deref(&self) -> &PgPool {
        &self.pool
    }
}

impl Drop for PoolLease {
    fn drop(&mut self) {
        // Recency is "last released", so a pool used by a long request isn't the first evicted
        // right after.
        self.touch();
    }
}

impl fmt::Debug for PoolLease {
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
    /// `max_connections` minus the connections reserved for superusers.
    pub available: u32,
    /// The worst case for the given number of replicas.
    pub required: u32,
}

/// Configures [`TenantPools`]. Created by [`TenantPools::builder`].
#[derive(Debug)]
pub struct TenantPoolsBuilder {
    admin: Option<std::result::Result<PgConnectOptions, sqlx::Error>>,
    tenant: Option<PgConnectOptions>,
    config: Config,
    max_concurrent_builds: usize,
}

impl Default for TenantPoolsBuilder {
    fn default() -> Self {
        Self {
            admin: None,
            tenant: None,
            config: Config {
                prefix: String::from("tenant_"),
                global_max: 100,
                per_tenant: 5,
                idle_timeout: Some(Duration::from_secs(60)),
                pool_idle_ttl: Duration::from_secs(300),
                acquire_timeout: Duration::from_secs(5),
                drain_timeout: Duration::from_secs(10),
                verify_database: true,
                template: None,
            },
            max_concurrent_builds: 8,
        }
    }
}

impl TenantPoolsBuilder {
    /// The server and credentials for administrative statements (`CREATE DATABASE`,
    /// `DROP DATABASE`), as a URL. The database in the URL is the one the admin pool connects to
    /// (usually `postgres`).
    #[must_use]
    pub fn admin_url(mut self, url: &str) -> Self {
        self.admin = Some(url.parse());
        self
    }

    /// Same as [`admin_url`](Self::admin_url), with options.
    #[must_use]
    pub fn admin_options(mut self, options: PgConnectOptions) -> Self {
        self.admin = Some(Ok(options));
        self
    }

    /// The server and credentials for tenant connections. The database is replaced by each
    /// tenant's. Defaults to the admin options; set it to connect tenants with a less privileged
    /// role.
    #[must_use]
    pub fn tenant_options(mut self, options: PgConnectOptions) -> Self {
        self.tenant = Some(options);
        self
    }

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

    /// Whether every new tenant connection checks `current_database()` against the tenant's
    /// database (default `true`). It costs one round-trip per connection opened, not per query.
    #[must_use]
    pub fn verify_database(mut self, verify: bool) -> Self {
        self.config.verify_database = verify;
        self
    }

    /// A database to copy when creating tenant databases (`CREATE DATABASE … TEMPLATE …`).
    /// Copying an already-migrated template is much faster than migrating from scratch.
    #[must_use]
    pub fn template_database(mut self, template: &str) -> Self {
        self.config.template = Some(template.to_owned());
        self
    }

    /// Builds the pools. No connection is opened yet.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] for missing or inconsistent settings, [`Error::InvalidDatabaseName`] for
    /// a bad prefix or template name, and [`Error::Sqlx`] for an unparsable admin URL.
    pub fn build(self) -> Result<TenantPools> {
        let admin_options = self
            .admin
            .ok_or(Error::Config("an admin URL or admin options are required"))??;
        let config = self.config;
        validate_prefix(&config.prefix)?;
        if let Some(template) = &config.template {
            database_name(
                "",
                &tenantry::TenantId::from(0_u64),
                &crate::DatabaseLocation::Named(template.clone()),
            )?;
        }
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
                tenant_options: self.tenant.unwrap_or_else(|| admin_options.clone()),
                admin_options,
                admin: OnceCell::new(),
                budget: Arc::new(Semaphore::new(budget)),
                builds: Semaphore::new(self.max_concurrent_builds),
                cache: Mutex::new(Cache::default()),
                epoch: Instant::now(),
                reaper_started: AtomicBool::new(false),
                pool_builds: AtomicU64::new(0),
                evictions: AtomicU64::new(0),
                config,
            }),
        })
    }
}
