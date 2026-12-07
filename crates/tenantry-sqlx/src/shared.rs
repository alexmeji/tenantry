//! The two strategies that share one database: [`RowLevel`] and [`SchemaPerTenant`].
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
//! So anything that takes a `PgPool`, such as plain sqlx, SeaORM or another library, gets isolated
//! connections inside a tenant scope, and connections with no tenant outside one. A connection is
//! never handed out with another tenant's setting: idle connections have none, and a task without
//! a tenant leaves it that way.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use sqlx::PgConnection;
use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};
use tenantry_postgres::sql::{self, TenantSetting};

use crate::error::{Error, Result};

/// A pool shared by all tenants, with the hooks described in the module docs.
#[derive(Clone)]
pub(crate) struct SharedPool {
    pub(crate) pool: PgPool,
    /// Distinguishes this pool from others in the same process, so a hook only applies a
    /// `TenantDb` that belongs to it.
    pub(crate) id: u64,
    pub(crate) transactions_only: bool,
}

/// Which shared strategy a pool serves.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Mode {
    RowLevel,
    Schema,
}

impl Mode {
    fn reset_sql(self) -> &'static str {
        match self {
            Self::RowLevel => sql::RESET_ROW_LEVEL,
            Self::Schema => sql::RESET_SCHEMA,
        }
    }
}

/// Puts `conn` in `setting`'s tenant, or clears it.
pub(crate) async fn apply(
    conn: &mut PgConnection,
    mode: Mode,
    setting: Option<&TenantSetting>,
    local: bool,
) -> Result<(), sqlx::Error> {
    match setting {
        // Bind parameters, not string formatting: the value never becomes SQL.
        Some(setting) => sqlx::query(sql::SET_CONFIG)
            .bind(setting.name())
            .bind(setting.value())
            .bind(local)
            .execute(conn)
            .await
            .map(drop),
        None => sqlx::query(mode.reset_sql()).execute(conn).await.map(drop),
    }
}

/// Single-database tenancy: every tenant's rows live in the same tables, told apart by a tenant
/// column, and PostgreSQL Row-Level Security enforces the separation (see [`rls`](crate::rls)).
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
#[derive(Clone)]
pub struct RowLevel {
    pub(crate) shared: SharedPool,
}

impl RowLevel {
    /// Starts configuring a row-level pool connecting with `options`.
    #[must_use]
    pub fn builder(options: PgConnectOptions) -> SharedPoolBuilder<RowLevelMarker> {
        SharedPoolBuilder::new(options)
    }

    /// The tenant-aware pool. Inside a tenant scope its connections see only that tenant's rows;
    /// outside one they see none.
    ///
    /// With [`transaction_pooler`](SharedPoolBuilder::transaction_pooler) its connections never
    /// carry a tenant.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.shared.pool
    }
}

/// Schema-per-tenant: one database, one PostgreSQL schema per tenant (`{prefix}{id}`), selected
/// through each connection's `search_path`.
///
/// Its pool is tenant-aware: inside a tenant scope, any code using [`pool`](Self::pool) gets
/// connections whose `search_path` is that tenant's schema. Outside one, the `search_path` is a
/// schema that doesn't exist, so an unqualified table name fails rather than reading some other
/// tenant's table.
///
/// What this does and doesn't protect against: it stops code that *forgets* the tenant from
/// reaching tenant data. It doesn't stop code that names another schema explicitly
/// (`other_tenant.bookings`), since all tenants share one role. Per-tenant roles are planned as
/// defense in depth.
#[derive(Clone)]
pub struct SchemaPerTenant {
    pub(crate) shared: SharedPool,
    pub(crate) options: Arc<PgConnectOptions>,
    pub(crate) prefix: String,
    pub(crate) extra_search_path: Vec<String>,
}

impl SchemaPerTenant {
    /// Starts configuring a schema-per-tenant pool connecting with `options`.
    #[must_use]
    pub fn builder(options: PgConnectOptions) -> SharedPoolBuilder<SchemaMarker> {
        SharedPoolBuilder::new(options)
    }

    /// The tenant-aware pool. Inside a tenant scope its connections use that tenant's schema;
    /// outside one, unqualified names don't resolve.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.shared.pool
    }
}

impl fmt::Debug for RowLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowLevel")
            .field("transactions_only", &self.shared.transactions_only)
            .finish_non_exhaustive()
    }
}

impl fmt::Debug for SchemaPerTenant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaPerTenant")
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
pub struct SharedPoolBuilder<M> {
    options: PgConnectOptions,
    max_connections: u32,
    acquire_timeout: Duration,
    idle_timeout: Option<Duration>,
    allow_rls_bypass: bool,
    transactions_only: bool,
    prefix: String,
    extra_search_path: Vec<String>,
    _mode: std::marker::PhantomData<M>,
}

impl<M> fmt::Debug for SharedPoolBuilder<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SharedPoolBuilder")
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

impl<M> SharedPoolBuilder<M> {
    fn new(options: PgConnectOptions) -> Self {
        Self {
            options,
            max_connections: 10,
            acquire_timeout: Duration::from_secs(5),
            idle_timeout: Some(Duration::from_secs(600)),
            allow_rls_bypass: false,
            transactions_only: false,
            prefix: String::from("tenant_"),
            extra_search_path: Vec::new(),
            _mode: std::marker::PhantomData,
        }
    }

    /// The most connections the pool opens (default 10).
    #[must_use]
    pub fn max_connections(mut self, max: u32) -> Self {
        self.max_connections = max;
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

    /// Connect through a transaction-mode pooler (PgBouncer `pool_mode = transaction`, RDS Proxy,
    /// and similar).
    ///
    /// Such poolers may run consecutive statements of one client connection on different server
    /// connections, so a tenant setting on a bare connection could apply to another tenant's
    /// statements. With this option the pool never puts its connections in a tenant,
    /// [`TenantDb::acquire`](crate::TenantDb::acquire) and
    /// [`TenantDb::pool`](crate::TenantDb::pool) fail with [`Error::TransactionRequired`], and
    /// tenant work goes through [`TenantDb::begin`](crate::TenantDb::begin), whose setting is local
    /// to the transaction.
    #[must_use]
    pub fn transaction_pooler(mut self) -> Self {
        self.transactions_only = true;
        self
    }

    async fn connect(&self, mode: Mode) -> Result<SharedPool> {
        static NEXT_ID: AtomicU64 = AtomicU64::new(1);
        let id = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        // Behind a transaction-mode pooler, a session-level tenant setting is unsafe: hooks only
        // ever clear it.
        let ambient = !self.transactions_only;

        let pool = PgPoolOptions::new()
            .max_connections(self.max_connections)
            .min_connections(0)
            .acquire_timeout(self.acquire_timeout)
            .idle_timeout(self.idle_timeout)
            .after_connect(move |conn, _| {
                // Read synchronously, in the task acquiring the connection.
                let setting = ambient.then(|| crate::db::ambient_setting(id)).flatten();
                Box::pin(async move { apply(conn, mode, setting.as_ref(), false).await })
            })
            .before_acquire(move |conn, _| {
                let setting = ambient.then(|| crate::db::ambient_setting(id)).flatten();
                Box::pin(async move {
                    // Idle connections never carry a tenant (`after_release` clears it, or the
                    // connection is closed), so without a tenant there is nothing to do.
                    if let Some(setting) = setting {
                        apply(conn, mode, Some(&setting), false).await?;
                    }
                    Ok(true)
                })
            })
            .after_release(move |conn, _| {
                Box::pin(async move {
                    // Keep the connection only if the reset worked; otherwise sqlx closes it.
                    match apply(conn, mode, None, false).await {
                        Ok(()) => Ok(true),
                        Err(err) => {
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
        })
    }
}

impl SharedPoolBuilder<RowLevelMarker> {
    /// Starts even if the role bypasses Row-Level Security (a superuser, or `BYPASSRLS`).
    ///
    /// With such a role, policies are ignored and every tenant sees every row. Only for tooling
    /// that must see all tenants; never for application traffic.
    #[must_use]
    pub fn allow_rls_bypass(mut self) -> Self {
        self.allow_rls_bypass = true;
        self
    }

    /// Connects (one connection, to validate the settings) and checks the role.
    ///
    /// # Errors
    ///
    /// [`Error::RlsBypass`] if the role ignores Row-Level Security, and connection errors.
    pub async fn build(self) -> Result<RowLevel> {
        let shared = self.connect(Mode::RowLevel).await?;
        let bypasses: bool = sqlx::query_scalar(sql::ROLE_BYPASSES_RLS)
            .fetch_one(&shared.pool)
            .await?;
        if bypasses && !self.allow_rls_bypass {
            shared.pool.close().await;
            return Err(Error::RlsBypass);
        }
        Ok(RowLevel { shared })
    }
}

impl SharedPoolBuilder<SchemaMarker> {
    /// The prefix of tenant schema names (default `tenant_`). Must match `[a-z_][a-z0-9_]*`.
    #[must_use]
    pub fn schema_prefix(mut self, prefix: &str) -> Self {
        prefix.clone_into(&mut self.prefix);
        self
    }

    /// Schemas to keep on the `search_path` after the tenant's, such as `public` for shared
    /// extensions. Tables in them are reachable by every tenant, so keep tenant data out of them.
    #[must_use]
    pub fn extra_search_path<I, S>(mut self, schemas: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.extra_search_path = schemas.into_iter().map(Into::into).collect();
        self
    }

    /// Connects (one connection, to validate the settings).
    ///
    /// # Errors
    ///
    /// [`Error::InvalidName`] for a bad prefix or extra schema, and connection errors.
    pub async fn build(self) -> Result<SchemaPerTenant> {
        tenantry_postgres::validate_prefix(&self.prefix)?;
        for schema in &self.extra_search_path {
            tenantry_postgres::object_name(
                "",
                &tenantry::TenantId::from(0_u64),
                &tenantry_postgres::DatabaseLocation::Named(schema.clone()),
            )?;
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
