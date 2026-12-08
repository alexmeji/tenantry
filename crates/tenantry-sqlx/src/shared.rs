//! The two strategies that share one database server: [`RowLevel`] and [`SchemaPerTenant`].
//!
//! # Tenant-aware pools
//!
//! A shared pool puts every connection it hands out in the tenant of the task asking for it.
//!
//! sqlx runs its pool hooks inside the future of the task that acquires the connection, so the
//! hooks can read that task's tenant context:
//!
//! - `after_connect` runs for new connections;
//! - `before_acquire` runs for idle ones;
//! - `after_release` clears the tenant when the connection goes back to the pool. If clearing
//!   fails, the connection is closed instead of reused.
//!
//! So anything that takes the pool, such as plain sqlx, SeaORM or another library, gets isolated
//! connections inside a tenant scope, and connections with no tenant outside one. A connection is
//! never handed out with another tenant's setting: idle connections have none, and a task without
//! a tenant leaves it that way.
//!
//! What "a tenant" means depends on the engine: a `search_path` or a Row-Level Security setting
//! on PostgreSQL, the default database (`USE`) on MySQL.

// With SQLite alone nothing builds a shared pool.
#![cfg_attr(not(any(feature = "postgres", feature = "mysql")), allow(dead_code))]

use std::collections::HashMap;
use std::fmt;
use std::marker::PhantomData;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use sqlx::Pool;
use sqlx::pool::PoolOptions;

use tenantry::TenantId;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::backend::{Backend, Mode, Options};
use crate::error::{Error, Result};

/// A pool shared by all tenants, with the hooks described in the module docs.
pub(crate) struct SharedPool<DB: Backend> {
    pub(crate) pool: Pool<DB>,
    /// Distinguishes this pool from others in the same process, so a hook only applies a
    /// `TenantDb` that belongs to it.
    pub(crate) id: u64,
    pub(crate) transactions_only: bool,
    pub(crate) per_tenant: Option<Arc<TenantLimits>>,
}

impl<DB: Backend> Clone for SharedPool<DB> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            id: self.id,
            transactions_only: self.transactions_only,
            per_tenant: self.per_tenant.clone(),
        }
    }
}

/// The per-tenant connection cap of a shared pool: one semaphore per tenant holding connections,
/// removed again when the tenant holds none.
pub(crate) struct TenantLimits {
    max: u32,
    timeout: Duration,
    tenants: Mutex<HashMap<TenantId, Arc<Semaphore>>>,
}

impl TenantLimits {
    fn tenants(&self) -> std::sync::MutexGuard<'_, HashMap<TenantId, Arc<Semaphore>>> {
        // Single map operations only: a poisoned lock holds consistent data.
        self.tenants.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits for one of `tenant`'s connection slots, up to the pool's acquire timeout.
    pub(crate) async fn acquire(self: &Arc<Self>, tenant: &TenantId) -> Result<TenantPermit> {
        let semaphore = Arc::clone(
            self.tenants()
                .entry(tenant.clone())
                .or_insert_with(|| Arc::new(Semaphore::new(self.max as usize))),
        );
        let mut slot = TenantPermit {
            permit: None,
            semaphore: Arc::clone(&semaphore),
            limits: Arc::clone(self),
            tenant: tenant.clone(),
        };
        let Ok(Ok(permit)) = tokio::time::timeout(self.timeout, semaphore.acquire_owned()).await
        else {
            crate::metrics::count(crate::metrics::TENANT_BUSY);
            return Err(Error::TenantBusy);
        };
        slot.permit = Some(permit);
        Ok(slot)
    }
}

/// One connection slot of a tenant. Dropping it frees the slot, and forgets the tenant's
/// semaphore when nobody else uses it.
pub(crate) struct TenantPermit {
    permit: Option<OwnedSemaphorePermit>,
    semaphore: Arc<Semaphore>,
    limits: Arc<TenantLimits>,
    tenant: TenantId,
}

impl Drop for TenantPermit {
    fn drop(&mut self) {
        drop(self.permit.take());
        let mut tenants = self.limits.tenants();
        // Under the map lock nobody can take a new reference, so two references (the map's and
        // ours) means no one else holds or waits for a slot.
        if Arc::strong_count(&self.semaphore) == 2 {
            tenants.remove(&self.tenant);
        }
    }
}

/// Single-database tenancy: every tenant's rows live in the same tables, told apart by a tenant
/// column, and the database enforces the separation. **PostgreSQL only**, with Row-Level Security
/// (see [`rls`](crate::rls)): MySQL and SQLite have no equivalent that the database itself
/// enforces.
///
/// Its pool is tenant-aware: inside a tenant scope, any code using [`pool`](Self::pool) gets
/// connections that only see that tenant's rows.
///
/// ```no_run
/// # async fn example() -> Result<(), tenantry_sqlx::Error> {
/// use tenantry_sqlx::RowLevel;
///
/// // Connect as the application role: not a superuser, no BYPASSRLS.
/// let row_level = RowLevel::builder("postgres://app:secret@db.internal/hotels".parse()?)
///     .max_connections(20)
///     .build()
///     .await?;
/// # Ok(()) }
/// ```
pub struct RowLevel<DB: Backend> {
    pub(crate) shared: SharedPool<DB>,
}

impl<DB: Backend> Clone for RowLevel<DB> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
        }
    }
}

impl<DB: Backend> RowLevel<DB> {
    /// The tenant-aware pool. Inside a tenant scope its connections see only that tenant's rows;
    /// outside one they see none.
    ///
    /// With `transaction_pooler()` its connections never carry a tenant.
    #[must_use]
    pub fn pool(&self) -> &Pool<DB> {
        &self.shared.pool
    }
}

/// Schema per tenant: one database server, one schema per tenant (`{prefix}{id}`), selected on
/// every connection.
///
/// - **PostgreSQL:** a schema in one database, selected through the `search_path`. Outside a
///   tenant scope the `search_path` is a schema that doesn't exist, so an unqualified table name
///   fails rather than reading some other tenant's table.
/// - **MySQL:** schemas *are* databases, selected with `USE`. Outside a tenant scope the
///   connection uses an empty database, `tenantry_no_tenant`, so unqualified names fail the same
///   way.
///
/// Its pool is tenant-aware: inside a tenant scope, any code using [`pool`](Self::pool) gets
/// connections on that tenant's schema.
///
/// What this does and doesn't protect against: it stops code that *forgets* the tenant from
/// reaching tenant data. It doesn't stop code that names another schema explicitly
/// (`other_tenant.bookings`), since all tenants share one database role.
///
/// When a connection goes back to the pool, its tenant is cleared and session state is dropped:
/// on PostgreSQL temporary tables and advisory locks, and a connection still inside a transaction
/// opened with raw SQL is closed; on MySQL an open transaction is rolled back, and a connection
/// that set user variables (`SET @x = ...`) is closed, since MySQL can't clear them without
/// reconnecting. That check reads `performance_schema`, so the pool's user needs
/// `GRANT SELECT ON performance_schema.user_variables_by_thread`; `build` fails without it (see
/// `allow_user_variables` on the MySQL builder).
///
/// One pool serves every tenant. By default there is no per-tenant cap, so a tenant running many
/// slow queries can hold all of its connections: set
/// [`max_connections_per_tenant`](SharedPoolBuilder::max_connections_per_tenant), or use a
/// database per tenant.
///
/// On MySQL every checkout switches database, and MySQL binds prepared statements to the database
/// they were prepared in, so a connection's statement cache is cleared each time and queries are
/// prepared again on their first run in each checkout. On hot paths, a database per tenant (a pool
/// per tenant, caches intact) is faster.
pub struct SchemaPerTenant<DB: Backend> {
    pub(crate) shared: SharedPool<DB>,
    pub(crate) options: Arc<Options<DB>>,
    pub(crate) prefix: String,
    pub(crate) extra_search_path: Vec<String>,
}

impl<DB: Backend> Clone for SchemaPerTenant<DB> {
    fn clone(&self) -> Self {
        Self {
            shared: self.shared.clone(),
            options: Arc::clone(&self.options),
            prefix: self.prefix.clone(),
            extra_search_path: self.extra_search_path.clone(),
        }
    }
}

impl<DB: Backend> SchemaPerTenant<DB> {
    /// The tenant-aware pool. Inside a tenant scope its connections use that tenant's schema;
    /// outside one, unqualified names don't resolve.
    #[must_use]
    pub fn pool(&self) -> &Pool<DB> {
        &self.shared.pool
    }
}

impl<DB: Backend> fmt::Debug for RowLevel<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowLevel")
            .field("backend", &<DB as sqlx::Database>::NAME)
            .field("transactions_only", &self.shared.transactions_only)
            .finish_non_exhaustive()
    }
}

impl<DB: Backend> fmt::Debug for SchemaPerTenant<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaPerTenant")
            .field("backend", &<DB as sqlx::Database>::NAME)
            .field("prefix", &self.prefix)
            .field("extra_search_path", &self.extra_search_path)
            .field("transactions_only", &self.shared.transactions_only)
            .finish_non_exhaustive()
    }
}

/// Marker for building a [`RowLevel`].
#[derive(Debug)]
pub struct RowLevelMarker;
/// Marker for building a [`SchemaPerTenant`].
#[derive(Debug)]
pub struct SchemaMarker;

/// Configures a shared pool ([`RowLevel`] or [`SchemaPerTenant`]).
pub struct SharedPoolBuilder<DB: Backend, M> {
    pub(crate) options: Options<DB>,
    max_connections: u32,
    acquire_timeout: Duration,
    idle_timeout: Option<Duration>,
    #[cfg_attr(not(feature = "postgres"), allow(dead_code))]
    pub(crate) allow_rls_bypass: bool,
    pub(crate) transactions_only: bool,
    per_tenant: Option<u32>,
    /// MySQL: close connections that come back with user variables set.
    pub(crate) check_user_variables: bool,
    pub(crate) prefix: String,
    pub(crate) extra_search_path: Vec<String>,
    _mode: PhantomData<M>,
}

impl<DB: Backend, M> fmt::Debug for SharedPoolBuilder<DB, M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedPoolBuilder")
            .field("backend", &<DB as sqlx::Database>::NAME)
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

impl<DB: Backend, M> SharedPoolBuilder<DB, M> {
    pub(crate) fn new(options: Options<DB>) -> Self {
        Self {
            options,
            max_connections: 10,
            acquire_timeout: Duration::from_secs(5),
            idle_timeout: Some(Duration::from_secs(600)),
            allow_rls_bypass: false,
            transactions_only: false,
            per_tenant: None,
            check_user_variables: true,
            prefix: String::from("tenant_"),
            extra_search_path: Vec::new(),
            _mode: PhantomData,
        }
    }

    /// The most connections the pool opens (default 10).
    #[must_use]
    pub fn max_connections(mut self, max: u32) -> Self {
        self.max_connections = max;
        self
    }

    /// The most connections one tenant may hold at a time through [`TenantDb`](crate::TenantDb)'s
    /// `acquire` and `begin` (default: no limit).
    ///
    /// Without it, one tenant running many slow queries can hold every connection of the shared
    /// pool. With it, that tenant waits for its own connections, up to the acquire timeout and
    /// then with [`Error::TenantBusy`](crate::Error::TenantBusy), while the others keep theirs.
    /// For example, 10 connections with at most 4 per tenant.
    ///
    /// Connections used through the bare pool ([`TenantDb::pool`](crate::TenantDb::pool), as ORMs
    /// do) aren't counted. Prefer `acquire` and `begin` where the limit matters.
    ///
    /// # Panics
    ///
    /// If `max` is 0.
    #[must_use]
    pub fn max_connections_per_tenant(mut self, max: u32) -> Self {
        assert!(max > 0, "max_connections_per_tenant must be at least 1");
        self.per_tenant = Some(max);
        self
    }

    /// How long to wait for a connection (default 5s).
    #[must_use]
    pub fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    /// How long a connection may sit idle before it is closed (default 10 minutes).
    #[must_use]
    pub fn idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.idle_timeout = timeout.into();
        self
    }

    pub(crate) async fn connect(&self, mode: Mode) -> Result<SharedPool<DB>> {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        // Behind a transaction-mode pooler, a session-level tenant setting is unsafe: hooks only
        // ever clear it.
        let ambient = !self.transactions_only;
        let check_user_variables = self.check_user_variables;

        let pool = PoolOptions::<DB>::new()
            .max_connections(self.max_connections)
            .min_connections(0)
            .acquire_timeout(self.acquire_timeout)
            .idle_timeout(self.idle_timeout)
            // No ping before handing out an idle connection: inside a tenant scope the hook's
            // own statement checks the connection, and a dead one is replaced. Outside a scope a
            // dead connection surfaces as an error on first use.
            .test_before_acquire(false)
            .after_connect(move |conn, _| {
                // Read synchronously, in the task acquiring the connection.
                let setting = ambient
                    .then(|| crate::db::ambient_setting::<DB>(id))
                    .flatten();
                Box::pin(async move { DB::apply(conn, mode, setting.as_ref(), false).await })
            })
            .before_acquire(move |conn, _| {
                let setting = ambient
                    .then(|| crate::db::ambient_setting::<DB>(id))
                    .flatten();
                Box::pin(async move {
                    // Idle connections never carry a tenant (`after_release` clears it, or the
                    // connection is closed), so without a tenant there is nothing to do.
                    if let Some(setting) = setting {
                        DB::apply(conn, mode, Some(&setting), false).await?;
                    }
                    Ok(true)
                })
            })
            .after_release(move |conn, _| {
                Box::pin(async move {
                    // Keep the connection only if it is clean again; otherwise sqlx closes it.
                    match DB::release(conn, mode, check_user_variables).await {
                        Ok(true) => Ok(true),
                        Ok(false) => {
                            crate::metrics::count_with(
                                crate::metrics::SHARED_CONNECTIONS_CLOSED,
                                "reason",
                                "session_state",
                            );
                            tracing::warn!(
                                "a tenant connection came back with session state that can't be \
                                 cleared (an open transaction or user variables); closing it"
                            );
                            Ok(false)
                        }
                        Err(err) => {
                            crate::metrics::count_with(
                                crate::metrics::SHARED_CONNECTIONS_CLOSED,
                                "reason",
                                "error",
                            );
                            tracing::warn!(
                                error = &err as &dyn std::error::Error,
                                "could not reset a tenant connection; closing it"
                            );
                            Ok(false)
                        }
                    }
                })
            })
            .connect_with(self.options.clone())
            .await?;

        Ok(SharedPool {
            pool,
            id,
            transactions_only: self.transactions_only,
            per_tenant: self.per_tenant.map(|max| {
                Arc::new(TenantLimits {
                    max,
                    timeout: self.acquire_timeout,
                    tenants: Mutex::new(HashMap::new()),
                })
            }),
        })
    }
}

impl<DB: Backend> SharedPoolBuilder<DB, SchemaMarker> {
    /// The prefix of tenant schema names (default `tenant_`). Must match `[a-z_][a-z0-9_]*`.
    #[must_use]
    pub fn schema_prefix(mut self, prefix: &str) -> Self {
        prefix.clone_into(&mut self.prefix);
        self
    }

    /// Validates the names, connects, and builds the [`SchemaPerTenant`].
    pub(crate) async fn build_schema(self) -> Result<SchemaPerTenant<DB>> {
        tenantry::database::validate_prefix(&self.prefix)?;
        for schema in &self.extra_search_path {
            tenantry::database::validate_name(schema)?;
        }
        let shared = self.connect(Mode::Schema).await?;
        Ok(SchemaPerTenant {
            shared,
            options: Arc::new(self.options),
            prefix: self.prefix,
            extra_search_path: self.extra_search_path,
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    #[tokio::test]
    async fn a_tenant_is_forgotten_once_it_holds_no_connection() {
        let limits = Arc::new(TenantLimits {
            max: 2,
            timeout: Duration::from_millis(50),
            tenants: Mutex::new(HashMap::new()),
        });
        let alpha = TenantId::new("alpha").unwrap();
        let a = limits.acquire(&alpha).await.unwrap();
        let b = limits.acquire(&alpha).await.unwrap();
        assert!(matches!(
            limits.acquire(&alpha).await,
            Err(Error::TenantBusy)
        ));
        // A timed-out waiter doesn't leave the tenant behind either.
        drop(a);
        assert_eq!(limits.tenants().len(), 1);
        drop(b);
        assert!(limits.tenants().is_empty());
    }
}
