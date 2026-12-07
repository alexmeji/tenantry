//! The two strategies that share one database: [`RowLevel`] and [`SchemaPerTenant`].

use std::fmt;
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPool, PgPoolOptions};

use crate::error::{Error, Result};
use crate::location::validate_prefix;
use crate::rls::TENANT_SETTING;

/// The `search_path` of a schema-mode connection with no tenant. The schema doesn't exist, so an
/// unqualified table name fails instead of resolving somewhere unexpected.
pub(crate) const NO_TENANT_SCHEMA: &str = "tenantry_no_tenant";

/// Single-database tenancy: every tenant's rows live in the same tables, told apart by a tenant
/// column, and PostgreSQL Row-Level Security enforces the separation (see [`rls`](crate::rls)).
///
/// The pool is built by tenantry so that every connection is reset when it goes back to the pool:
/// a connection never carries one tenant's id into the next checkout. If the reset fails, the
/// connection is closed instead of reused.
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
    pub(crate) pool: PgPool,
    pub(crate) transactions_only: bool,
}

impl RowLevel {
    /// Starts configuring a row-level pool connecting with `options`.
    #[must_use]
    pub fn builder(options: PgConnectOptions) -> SharedPoolBuilder<RowLevelMarker> {
        SharedPoolBuilder::new(options)
    }

    /// The underlying pool. Connections from it carry **no** tenant (tenant tables look empty);
    /// use [`TenantDb`](crate::TenantDb) for tenant work.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

/// Schema-per-tenant: one database, one PostgreSQL schema per tenant (`{prefix}{id}`), selected
/// through each connection's `search_path`.
///
/// A connection gets the tenant's schema when it is checked out, and is reset to a schema that
/// doesn't exist when it goes back to the pool, so an unqualified table name with no tenant fails
/// rather than reading some other tenant's table.
///
/// What this does and doesn't protect against: it stops code that *forgets* the tenant from
/// reaching tenant data. It doesn't stop code that names another schema explicitly
/// (`other_tenant.bookings`), since all tenants share one role. Per-tenant roles are planned as
/// defense in depth.
#[derive(Clone)]
pub struct SchemaPerTenant {
    pub(crate) pool: PgPool,
    pub(crate) options: std::sync::Arc<PgConnectOptions>,
    pub(crate) prefix: String,
    pub(crate) extra_search_path: Vec<String>,
    pub(crate) transactions_only: bool,
}

impl SchemaPerTenant {
    /// Starts configuring a schema-per-tenant pool connecting with `options`.
    #[must_use]
    pub fn builder(options: PgConnectOptions) -> SharedPoolBuilder<SchemaMarker> {
        SharedPoolBuilder::new(options)
    }

    /// The underlying pool. Connections from it have no tenant schema; use
    /// [`TenantDb`](crate::TenantDb) for tenant work.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// The `search_path` value for `schema`.
    pub(crate) fn search_path(&self, schema: &str) -> String {
        std::iter::once(schema)
            .chain(self.extra_search_path.iter().map(String::as_str))
            .map(crate::location::quote_ident)
            .collect::<Vec<_>>()
            .join(", ")
    }
}

impl fmt::Debug for RowLevel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RowLevel").finish_non_exhaustive()
    }
}

impl fmt::Debug for SchemaPerTenant {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchemaPerTenant")
            .field("prefix", &self.prefix)
            .field("extra_search_path", &self.extra_search_path)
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
    /// statements. With this option [`TenantDb::acquire`](crate::TenantDb::acquire) fails with
    /// [`Error::TransactionRequired`] and tenant work goes through
    /// [`TenantDb::begin`](crate::TenantDb::begin), whose setting is local to the transaction.
    #[must_use]
    pub fn transaction_pooler(mut self) -> Self {
        self.transactions_only = true;
        self
    }

    fn pool_options(&self, reset_sql: &'static str) -> PgPoolOptions {
        PgPoolOptions::new()
            .max_connections(self.max_connections)
            .min_connections(0)
            .acquire_timeout(self.acquire_timeout)
            .idle_timeout(self.idle_timeout)
            .after_connect(move |conn, _| {
                Box::pin(async move {
                    sqlx::query(reset_sql).execute(&mut *conn).await?;
                    Ok(())
                })
            })
            .after_release(move |conn, _| {
                Box::pin(async move {
                    // Keep the connection only if the reset worked; otherwise sqlx closes it.
                    match sqlx::query(reset_sql).execute(&mut *conn).await {
                        Ok(_) => Ok(true),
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
        const RESET: &str = "SELECT set_config('tenantry.tenant_id', '', false)";
        debug_assert!(RESET.contains(TENANT_SETTING));
        let pool = self
            .pool_options(RESET)
            .connect_with(self.options.clone())
            .await?;

        let bypasses: bool = sqlx::query_scalar(
            "SELECT rolsuper OR rolbypassrls FROM pg_roles WHERE rolname = current_user",
        )
        .fetch_one(&pool)
        .await?;
        if bypasses && !self.allow_rls_bypass {
            pool.close().await;
            return Err(Error::RlsBypass);
        }
        Ok(RowLevel {
            pool,
            transactions_only: self.transactions_only,
        })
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
    /// [`Error::InvalidDatabaseName`] for a bad prefix, and connection errors.
    pub async fn build(self) -> Result<SchemaPerTenant> {
        const RESET: &str = "SELECT set_config('search_path', 'tenantry_no_tenant', false)";
        debug_assert!(RESET.contains(NO_TENANT_SCHEMA));
        validate_prefix(&self.prefix)?;
        let pool = self
            .pool_options(RESET)
            .connect_with(self.options.clone())
            .await?;
        Ok(SchemaPerTenant {
            pool,
            options: std::sync::Arc::new(self.options),
            prefix: self.prefix,
            extra_search_path: self.extra_search_path,
            transactions_only: self.transactions_only,
        })
    }
}
