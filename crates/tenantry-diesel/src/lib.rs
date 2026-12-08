//! [Diesel](https://diesel.rs) support for [`tenantry`], on
//! [`diesel-async`](https://docs.rs/diesel-async) and PostgreSQL.
//!
//! A [`TenantPool`] is a connection pool shared by every tenant, with one of two strategies:
//!
//! - **Schema per tenant** ([`TenantPool::schema`]): each tenant's tables live in its own schema,
//!   `{prefix}{tenant id}`, selected through the `search_path`.
//! - **Row-level** ([`TenantPool::row_level`]): one set of tables with a tenant column, filtered by
//!   Row-Level Security policies that read the `tenantry.tenant_id` setting (see
//!   [`tenantry_postgres::rls`]).
//!
//! Tenant queries run in [`TenantPool::transaction`], which reads the current tenant from the
//! tenant scope and sets it with `set_config(..., true)`: local to the transaction, so it can't
//! outlive it, whatever the closure does or however it ends. There is no other way to get a
//! connection. Session-level state a callback creates anyway (a temporary table, a `SET`
//! without `LOCAL`, a held cursor) is discarded before the connection is used again.
//!
//! ```no_run
//! use diesel::prelude::*;
//! use diesel_async::RunQueryDsl;
//! use tenantry_diesel::{Error, TenantPool};
//!
//! diesel::table! { rooms (id) { id -> Int4, name -> Text } }
//!
//! # async fn example() -> Result<(), Error> {
//! let pool = TenantPool::schema("postgres://app@localhost/hotels", "tenant_")?
//!     .max_size(16)
//!     .build()
//!     .await?;
//!
//! // Inside a tenant scope (a request through TenancyLayer, a job run with Tenancy::run...):
//! let names: Vec<String> = pool
//!     .transaction(async |conn| Ok::<_, Error>(rooms::table.select(rooms::name).load(conn).await?))
//!     .await?;
//! # Ok(()) }
//! ```
//!
//! Database per tenant isn't offered here: it needs a pool per tenant under a global connection
//! budget, which `tenantry-sqlx` implements. Use it for those tenants, or run Diesel over the
//! connections it hands out with diesel-async's `AsyncConnectionWrapper`.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use deadpool::managed::{PoolError, TimeoutType};

use diesel::QueryableByName;
use diesel::sql_types::{Bool, Text};
use diesel_async::SimpleAsyncConnection as _;
use diesel_async::pooled_connection::RecyclingMethod;
use diesel_async::pooled_connection::deadpool::Pool;
use diesel_async::pooled_connection::{AsyncDieselConnectionManager, ManagerConfig};
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, TransactionManager};
use tenantry::database::{DatabaseLocation, object_name, validate_prefix};
use tenantry_postgres::sql::{DISCARD_SESSION_STATE, RESET_ROW_LEVEL, RESET_SCHEMA, TenantSetting};

/// What went wrong.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// No tenant scope, or another tenancy error.
    #[error(transparent)]
    Tenancy(#[from] tenantry::TenancyError),
    /// A tenant id or prefix makes an invalid schema name.
    #[error(transparent)]
    InvalidName(#[from] tenantry::database::InvalidName),
    /// No connection could be had from the pool.
    #[error("connection pool: {0}")]
    Pool(String),
    /// Every connection stayed in use for the
    /// [acquire timeout](TenantPoolBuilder::acquire_timeout). Usually answered with
    /// `503 Service Unavailable`.
    #[error("every connection is in use; none was free within the acquire timeout")]
    Exhausted,
    /// A query failed.
    #[error(transparent)]
    Query(#[from] diesel::result::Error),
    /// The pool's role ignores Row-Level Security (a superuser, or `BYPASSRLS`), so the
    /// row-level strategy would isolate nothing.
    #[error(
        "the database role bypasses row-level security (superuser or BYPASSRLS); connect as a \
         role without it"
    )]
    RoleBypassesRls,
}

#[derive(Clone)]
enum Strategy {
    Schema { prefix: String, extra: Vec<String> },
    RowLevel,
}

/// A PostgreSQL connection pool shared by every tenant. Cheap to clone.
#[derive(Clone)]
pub struct TenantPool {
    pool: Pool<AsyncPgConnection>,
    strategy: Arc<Strategy>,
}

impl fmt::Debug for TenantPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let status = self.pool.status();
        f.debug_struct("TenantPool")
            .field(
                "strategy",
                &match &*self.strategy {
                    Strategy::Schema { .. } => "schema",
                    Strategy::RowLevel => "row_level",
                },
            )
            .field("size", &status.size)
            .field("max_size", &status.max_size)
            .finish_non_exhaustive()
    }
}

impl TenantPool {
    /// A pool for schema-per-tenant isolation: tenant `acme` uses schema `{prefix}acme`.
    ///
    /// Connections start with a `search_path` that names no schema, so code that reaches the
    /// database outside [`transaction`](Self::transaction) finds no tenant's tables.
    ///
    /// # Errors
    ///
    /// If `prefix` isn't `[a-z_][a-z0-9_]*` of at most 32 bytes.
    pub fn schema(url: &str, prefix: &str) -> Result<TenantPoolBuilder, Error> {
        validate_prefix(prefix)?;
        Ok(TenantPoolBuilder::new(
            url,
            Strategy::Schema {
                prefix: prefix.to_owned(),
                extra: Vec::new(),
            },
        ))
    }

    /// A pool for row-level isolation through Row-Level Security policies on
    /// `tenantry.tenant_id`. [`build`](TenantPoolBuilder::build) refuses a role that bypasses
    /// them.
    pub fn row_level(url: &str) -> TenantPoolBuilder {
        TenantPoolBuilder::new(url, Strategy::RowLevel)
    }

    /// Runs `callback` in a transaction as the current tenant, and commits if it returns `Ok`.
    ///
    /// The tenant is set with `set_config(..., true)`, which PostgreSQL undoes when the
    /// transaction ends, by commit, rollback or a dropped connection.
    ///
    /// # Errors
    ///
    /// [`Error::Tenancy`] outside a tenant scope, pool and query errors, and whatever `callback`
    /// returns. If the future is dropped mid-transaction, the pool discards the connection.
    pub async fn transaction<R, E, F>(&self, callback: F) -> Result<R, E>
    where
        F: AsyncFnOnce(&mut AsyncPgConnection) -> Result<R, E>,
        E: From<Error>,
    {
        let setting = self.setting().map_err(E::from)?;
        let mut conn = self
            .pool
            .get()
            .await
            .map_err(|err| E::from(pool_error(err)))?;
        let conn: &mut AsyncPgConnection = &mut conn;

        type Tm = <AsyncPgConnection as AsyncConnection>::TransactionManager;
        Tm::begin_transaction(conn)
            .await
            .map_err(|err| E::from(err.into()))?;
        let set = diesel::sql_query("SELECT set_config($1, $2, true)")
            .bind::<Text, _>(setting.name())
            .bind::<Text, _>(setting.value())
            .execute(conn)
            .await;
        if let Err(err) = set {
            let _ = Tm::rollback_transaction(conn).await;
            return Err(E::from(err.into()));
        }

        match callback(conn).await {
            Ok(value) => {
                Tm::commit_transaction(conn)
                    .await
                    .map_err(|err| E::from(err.into()))?;
                Ok(value)
            }
            Err(err) => {
                if let Err(rollback) = Tm::rollback_transaction(conn).await {
                    tracing::warn!(error = %rollback, "rollback after a failed tenant transaction failed");
                }
                Err(err)
            }
        }
    }

    /// The setting for the current tenant.
    fn setting(&self) -> Result<TenantSetting, Error> {
        let ctx = tenantry::current()?;
        Ok(match &*self.strategy {
            Strategy::Schema { prefix, extra } => {
                let schema = object_name(prefix, ctx.id(), &DatabaseLocation::Default)?;
                TenantSetting::search_path(&schema, extra)
            }
            Strategy::RowLevel => TenantSetting::tenant_id(ctx.id()),
        })
    }
}

/// Configures a [`TenantPool`].
pub struct TenantPoolBuilder {
    url: String,
    strategy: Strategy,
    max_size: usize,
    acquire_timeout: Duration,
}

impl fmt::Debug for TenantPoolBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No URL: it may hold a password.
        f.debug_struct("TenantPoolBuilder")
            .field("max_size", &self.max_size)
            .field("acquire_timeout", &self.acquire_timeout)
            .finish_non_exhaustive()
    }
}

impl TenantPoolBuilder {
    fn new(url: &str, strategy: Strategy) -> Self {
        Self {
            url: url.to_owned(),
            strategy,
            max_size: 10,
            acquire_timeout: Duration::from_secs(5),
        }
    }

    /// The most connections the pool opens (default 10).
    #[must_use]
    pub fn max_size(mut self, max_size: usize) -> Self {
        self.max_size = max_size.max(1);
        self
    }

    /// How long [`TenantPool::transaction`] waits for a free connection when all
    /// [`max_size`](Self::max_size) are in use, before it fails with [`Error::Exhausted`]
    /// (default 5 seconds).
    #[must_use]
    pub const fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    /// Schemas searched after the tenant's, such as `public` for shared extensions. Schema
    /// strategy only.
    #[must_use]
    pub fn extra_search_path<I, S>(mut self, schemas: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if let Strategy::Schema { extra, .. } = &mut self.strategy {
            extra.extend(schemas.into_iter().map(Into::into));
        }
        self
    }

    /// Builds the pool and checks the server: opens one connection, and with the row-level
    /// strategy refuses a role that bypasses Row-Level Security.
    ///
    /// # Errors
    ///
    /// Connection errors and [`Error::RoleBypassesRls`].
    pub async fn build(self) -> Result<TenantPool, Error> {
        // Outside a tenant transaction: a `search_path` naming a schema that never exists, or an
        // empty tenant id, so nothing resolves to a tenant's data.
        let reset = match self.strategy {
            Strategy::Schema { .. } => RESET_SCHEMA,
            Strategy::RowLevel => RESET_ROW_LEVEL,
        };
        let mut config = ManagerConfig::default();
        // A connection going back to the pool loses the session state a tenant could leave on
        // it: temporary tables (searched first, with no row-level security), held cursors,
        // session settings, advisory locks. Then it gets the no-tenant setting again.
        config.recycling_method =
            RecyclingMethod::CustomFunction(Box::new(move |conn: &mut AsyncPgConnection| {
                Box::pin(async move {
                    conn.batch_execute(&format!("{DISCARD_SESSION_STATE}; {reset}"))
                        .await
                })
            }));
        config.custom_setup = Box::new(move |url| {
            let url = url.to_owned();
            Box::pin(async move {
                let mut conn = AsyncPgConnection::establish(&url).await?;
                diesel::sql_query(reset)
                    .execute(&mut conn)
                    .await
                    .map_err(|err| diesel::ConnectionError::BadConnection(err.to_string()))?;
                Ok(conn)
            })
        });
        let manager =
            AsyncDieselConnectionManager::<AsyncPgConnection>::new_with_config(&self.url, config);
        let pool = Pool::builder(manager)
            .max_size(self.max_size)
            .runtime(deadpool::Runtime::Tokio1)
            .wait_timeout(Some(self.acquire_timeout))
            .build()
            .map_err(|err| Error::Pool(err.to_string()))?;

        let mut conn = pool.get().await.map_err(pool_error)?;
        if matches!(self.strategy, Strategy::RowLevel) {
            #[derive(QueryableByName)]
            struct Bypass {
                #[diesel(sql_type = Bool)]
                bypass: bool,
            }
            let role: Bypass = diesel::sql_query(
                "SELECT rolsuper OR rolbypassrls AS bypass FROM pg_roles WHERE rolname = current_user",
            )
            .get_result(&mut conn)
            .await?;
            if role.bypass {
                return Err(Error::RoleBypassesRls);
            }
        }
        drop(conn);
        tracing::debug!("tenant pool ready");
        Ok(TenantPool {
            pool,
            strategy: Arc::new(self.strategy),
        })
    }
}

/// A pool error as an [`Error`]: a wait that timed out is [`Error::Exhausted`].
fn pool_error<E: fmt::Display>(err: PoolError<E>) -> Error {
    match err {
        PoolError::Timeout(TimeoutType::Wait) => Error::Exhausted,
        err => Error::Pool(err.to_string()),
    }
}
