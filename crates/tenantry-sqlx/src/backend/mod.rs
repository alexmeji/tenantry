//! What tenantry needs from each database engine.
//!
//! The pool cache, the connection budget, [`TenantDb`](crate::generic::TenantDb), provisioning
//! and fleet migrations are written once, generically. Everything that differs between engines
//! (DDL, how a connection is put in a tenant, how to check which database a connection is on)
//! sits behind [`Backend`], implemented for PostgreSQL, MySQL and SQLite.
//!
//! `Backend` is sealed: its methods are an implementation detail, hidden from the docs and free
//! to change in minor releases. Use it only as a bound, as in `TenantDb<DB: Backend>`.

use std::collections::HashSet;
use std::fmt;

use futures_util::future::BoxFuture;
use sqlx::Pool;
use sqlx::migrate::Migrator;
use tenantry::TenantId;

use crate::error::Result;

#[cfg(feature = "mysql")]
pub(crate) mod mysql;
#[cfg(feature = "postgres")]
pub(crate) mod postgres;
#[cfg(feature = "sqlite")]
pub(crate) mod sqlite;

/// The connection options of `DB`, such as `PgConnectOptions`.
pub type Options<DB> = <<DB as sqlx::Database>::Connection as sqlx::Connection>::Options;

mod sealed {
    pub trait Sealed {}
}

/// Which shared-pool strategy a connection serves.
#[doc(hidden)]
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// Schema per tenant.
    Schema,
    /// Row-level security.
    RowLevel,
}

/// A database engine tenantry supports: PostgreSQL, MySQL or SQLite. Sealed.
pub trait Backend: sqlx::Database + sealed::Sealed {
    // ---- database per tenant ----

    /// How to reach the server (or directory) where tenant databases live.
    #[doc(hidden)]
    type Server: Send + Sync + 'static;

    /// The settings that build a [`Server`](Self::Server).
    #[doc(hidden)]
    type ServerConfig: Default + fmt::Debug + Send;

    /// Validates the configuration and builds the server handle. Opens no connection.
    #[doc(hidden)]
    fn server(
        config: Self::ServerConfig,
        acquire_timeout: std::time::Duration,
    ) -> Result<Self::Server>;

    /// The options of a connection to `database`.
    #[doc(hidden)]
    fn tenant_options(server: &Self::Server, database: &str) -> Options<Self>;

    /// What [`current_database`](Self::current_database) returns on a connection to `database`.
    #[doc(hidden)]
    fn expected_database(server: &Self::Server, database: &str) -> String;

    /// Checks, once per [`TenantPools`](crate::TenantPools) before its first tenant pool, what can
    /// only be checked with a connection.
    #[doc(hidden)]
    fn check_server(_server: &Self::Server) -> BoxFuture<'_, Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Which database `conn` is connected to.
    #[doc(hidden)]
    fn current_database(conn: &mut Self::Connection) -> BoxFuture<'_, Result<String>>;

    /// Creates `database`, or fails with `Error::AlreadyExists`.
    #[doc(hidden)]
    fn create_database<'a>(
        server: &'a Self::Server,
        database: &'a str,
    ) -> BoxFuture<'a, Result<()>>;

    /// Drops `database`. Its pool is already closed.
    #[doc(hidden)]
    fn drop_database<'a>(server: &'a Self::Server, database: &'a str) -> BoxFuture<'a, Result<()>>;

    /// The server's `max_connections` and how many of them non-superusers may use, or `None`
    /// where there is no server (SQLite).
    #[doc(hidden)]
    fn connection_limit(server: &Self::Server) -> BoxFuture<'_, Result<Option<(u32, u32)>>>;

    /// Connections the server handle itself may open, outside the tenant budget.
    #[doc(hidden)]
    const ADMIN_CONNECTIONS: u32;

    // ---- migrations ----

    /// The versions recorded as applied in `migrator`'s table, if it exists.
    #[doc(hidden)]
    fn applied_versions<'a>(
        pool: &'a Pool<Self>,
        migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<HashSet<i64>>>;

    /// Runs `migrator` through `pool`.
    #[doc(hidden)]
    fn run_migrator<'a>(pool: &'a Pool<Self>, migrator: &'a Migrator) -> BoxFuture<'a, Result<()>>;

    // ---- shared pools (schema per tenant, row-level) ----

    /// What puts a shared connection in a tenant.
    #[doc(hidden)]
    type Setting: Clone + PartialEq + fmt::Debug + Send + Sync + 'static;

    /// Puts `conn` in `setting`'s tenant, or (with `None`) in no tenant. `local` scopes the
    /// setting to the current transaction where the engine supports it.
    #[doc(hidden)]
    fn apply<'c>(
        conn: &'c mut Self::Connection,
        mode: Mode,
        setting: Option<&'c Self::Setting>,
        local: bool,
    ) -> BoxFuture<'c, std::result::Result<(), sqlx::Error>>;

    /// Readies a shared connection for the pool when it is released: no tenant, and no session
    /// state a later tenant could read. `Ok(false)` means the connection can't be made clean and
    /// must be closed. `check_user_variables` (MySQL) closes connections that set user variables.
    #[doc(hidden)]
    fn release(
        conn: &mut Self::Connection,
        mode: Mode,
        check_user_variables: bool,
    ) -> BoxFuture<'_, std::result::Result<bool, sqlx::Error>>;

    /// The setting for a tenant's schema.
    #[doc(hidden)]
    fn schema_setting(schema: &str, extra_search_path: &[String]) -> Self::Setting;

    /// The setting for a tenant in row-level mode, or `None` if the engine has no row-level
    /// security.
    #[doc(hidden)]
    fn row_level_setting(tenant: &TenantId) -> Option<Self::Setting>;

    /// Whether `schema` exists.
    #[doc(hidden)]
    fn schema_exists<'a>(pool: &'a Pool<Self>, schema: &'a str) -> BoxFuture<'a, Result<bool>>;

    /// Creates `schema`.
    #[doc(hidden)]
    fn create_schema<'a>(pool: &'a Pool<Self>, schema: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Drops `schema` and everything in it.
    #[doc(hidden)]
    fn drop_schema<'a>(pool: &'a Pool<Self>, schema: &'a str) -> BoxFuture<'a, Result<()>>;

    /// Runs `migrator` with `schema` as the only schema, through a short-lived pool.
    #[doc(hidden)]
    fn migrate_schema<'a>(
        options: &'a Options<Self>,
        schema: &'a str,
        migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<Vec<i64>>>;

    // ---- testing ----

    /// What `conn` is bound to (database, schema, tenant setting), for isolation tests.
    #[doc(hidden)]
    fn fingerprint(conn: &mut Self::Connection) -> BoxFuture<'_, Result<String>>;
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
/// The server handle of PostgreSQL and MySQL: an admin pool for `CREATE`/`DROP DATABASE`, opened
/// on first use, and the options tenant connections start from.
#[doc(hidden)]
pub struct AdminServer<DB: sqlx::Database> {
    pub(crate) admin_options: Options<DB>,
    pub(crate) tenant_options: Options<DB>,
    pub(crate) admin: tokio::sync::OnceCell<Pool<DB>>,
    pub(crate) acquire_timeout: std::time::Duration,
    /// PostgreSQL only: the database new tenant databases are copied from.
    pub(crate) template: Option<String>,
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
impl<DB: sqlx::Database> fmt::Debug for AdminServer<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Options hold credentials: show neither.
        f.debug_struct("AdminServer")
            .field("template", &self.template)
            .finish_non_exhaustive()
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
impl<DB: sqlx::Database> AdminServer<DB> {
    pub(crate) async fn admin(&self) -> Result<&Pool<DB>> {
        self.admin
            .get_or_try_init(|| async {
                sqlx::pool::PoolOptions::<DB>::new()
                    .max_connections(ADMIN_MAX_CONNECTIONS)
                    .min_connections(0)
                    .acquire_timeout(self.acquire_timeout)
                    .idle_timeout(Some(std::time::Duration::from_secs(30)))
                    .connect_with(self.admin_options.clone())
                    .await
            })
            .await
            .map_err(Into::into)
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
/// Connections the admin pool may open. Outside the tenant budget; `verify` accounts for them.
pub(crate) const ADMIN_MAX_CONNECTIONS: u32 = 2;

#[cfg(any(feature = "postgres", feature = "mysql"))]
/// The settings of an [`AdminServer`].
#[doc(hidden)]
pub struct AdminConfig<O> {
    pub(crate) admin: Option<std::result::Result<O, sqlx::Error>>,
    pub(crate) tenant: Option<O>,
    pub(crate) template: Option<String>,
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
impl<O> fmt::Debug for AdminConfig<O> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // The options hold the password: show only whether they are set.
        f.debug_struct("AdminConfig")
            .field(
                "admin",
                &self.admin.as_ref().map(|r| r.as_ref().map(|_| "..")),
            )
            .field("tenant", &self.tenant.as_ref().map(|_| ".."))
            .field("template", &self.template)
            .finish()
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
impl<O> Default for AdminConfig<O> {
    fn default() -> Self {
        Self {
            admin: None,
            tenant: None,
            template: None,
        }
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
impl<O: Clone> AdminConfig<O> {
    pub(crate) fn into_parts(self) -> Result<(O, O, Option<String>)> {
        let admin = self.admin.ok_or(crate::Error::Config(
            "an admin URL or admin options are required",
        ))??;
        if let Some(template) = &self.template {
            tenantry::database::validate_name(template)?;
        }
        let tenant = self.tenant.unwrap_or_else(|| admin.clone());
        Ok((admin, tenant, self.template))
    }
}

/// Runs `migrator` through `pool` and returns the versions it applied.
///
/// This takes a pool rather than a connection: `Migrator::run` on a `&mut` connection hits a
/// higher-ranked lifetime limitation once the future must be `Send`, and the public workaround is
/// a pool.
pub(crate) async fn migrate<DB: Backend>(pool: &Pool<DB>, migrator: &Migrator) -> Result<Vec<i64>> {
    let before = DB::applied_versions(pool, migrator).await?;
    DB::run_migrator(pool, migrator).await?;
    Ok(migrator
        .iter()
        .filter(|m| !m.migration_type.is_down_migration() && !before.contains(&m.version))
        .map(|m| m.version)
        .collect())
}
