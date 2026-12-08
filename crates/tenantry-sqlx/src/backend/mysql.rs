//! MySQL. A schema is a database, so both strategies create databases; schema per tenant selects
//! them on a shared pool with `USE`.

use std::collections::HashSet;
use std::time::Duration;

use futures_util::future::BoxFuture;
use sqlx::migrate::Migrator;
use sqlx::mysql::{MySqlConnectOptions, MySqlConnection, MySqlPoolOptions};
// `AssertSqlSafe` marks SQL built at runtime. Database names spliced into it are validated by
// `tenantry::database::object_name` (`[a-z0-9_-]` only) and quoted; `USE` and the DDL can't take
// bind parameters.
use sqlx::{AssertSqlSafe, Connection as _, MySql, MySqlPool};
use tenantry::TenantId;

use super::{AdminConfig, AdminServer, Backend, Mode, Options};
use crate::error::{Error, Result};
use crate::pools::TenantPoolsBuilder;
use crate::shared::{SchemaMarker, SchemaPerTenant, SharedPoolBuilder};

/// The database shared connections use when they serve no tenant. It must exist and stay empty,
/// so that an unqualified table name outside a tenant scope fails.
pub(crate) const NO_TENANT_DATABASE: &str = "tenantry_no_tenant";

/// The user variables the current session has set.
const COUNT_USER_VARIABLES: &str = "SELECT COUNT(*) FROM performance_schema.user_variables_by_thread \
     WHERE thread_id = PS_CURRENT_THREAD_ID()";

/// Whether the session settings a tenant can change are still the server's defaults.
const SESSION_IS_CLEAN: &str = "@@session.autocommit = 1 \
     AND @@session.foreign_key_checks = @@global.foreign_key_checks \
     AND @@session.unique_checks = @@global.unique_checks \
     AND @@session.transaction_read_only = @@global.transaction_read_only \
     AND @@session.transaction_isolation = @@global.transaction_isolation \
     AND @@session.sql_safe_updates = @@global.sql_safe_updates";

/// Quotes a MySQL identifier. Names are validated first; doubling the backtick is MySQL's escape.
fn quote(name: &str) -> String {
    format!("`{}`", name.replace('`', "``"))
}

async fn database_exists(pool: &MySqlPool, database: &str) -> Result<bool> {
    let n: i64 = sqlx::query_scalar(
        "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?",
    )
    .bind(database)
    .fetch_one(pool)
    .await?;
    Ok(n > 0)
}

async fn create(pool: &MySqlPool, database: &str) -> Result<()> {
    if database_exists(pool, database).await? {
        return Err(Error::AlreadyExists(database.to_owned()));
    }
    sqlx::raw_sql(AssertSqlSafe(format!(
        "CREATE DATABASE {}",
        quote(database)
    )))
    .execute(pool)
    .await?;
    Ok(())
}

async fn drop_db(pool: &MySqlPool, database: &str) -> Result<()> {
    sqlx::raw_sql(AssertSqlSafe(format!(
        "DROP DATABASE IF EXISTS {}",
        quote(database)
    )))
    .execute(pool)
    .await?;
    Ok(())
}

/// `ER_BAD_DB_ERROR` (no such database) or `ER_DBACCESS_DENIED_ERROR` (no access to it).
fn is_missing_database(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .and_then(|e| e.try_downcast_ref::<sqlx::mysql::MySqlDatabaseError>())
        .is_some_and(|e| matches!(e.number(), 1044 | 1049))
}

impl super::sealed::Sealed for MySql {}

impl Backend for MySql {
    const ADMIN_CONNECTIONS: u32 = super::ADMIN_MAX_CONNECTIONS;

    type Server = AdminServer<MySql>;
    type ServerConfig = AdminConfig<MySqlConnectOptions>;
    /// The tenant's database.
    type Setting = String;

    fn server(config: Self::ServerConfig, acquire_timeout: Duration) -> Result<Self::Server> {
        let (admin_options, tenant_options, _template) = config.into_parts()?;
        Ok(AdminServer {
            admin_options,
            tenant_options,
            admin: tokio::sync::OnceCell::new(),
            acquire_timeout,
            template: None,
        })
    }

    fn tenant_options(server: &Self::Server, database: &str) -> Options<Self> {
        server.tenant_options.clone().database(database)
    }

    fn expected_database(_server: &Self::Server, database: &str) -> String {
        database.to_owned()
    }

    fn current_database(conn: &mut MySqlConnection) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move {
            let database: Option<String> = sqlx::query_scalar("SELECT DATABASE()")
                .fetch_one(conn)
                .await?;
            Ok(database.unwrap_or_default())
        })
    }

    fn create_database<'a>(
        server: &'a Self::Server,
        database: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { create(server.admin().await?, database).await })
    }

    fn drop_database<'a>(server: &'a Self::Server, database: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { drop_db(server.admin().await?, database).await })
    }

    fn connection_limit(server: &Self::Server) -> BoxFuture<'_, Result<Option<(u32, u32)>>> {
        Box::pin(async move {
            let max: i64 = sqlx::query_scalar("SELECT CAST(@@max_connections AS SIGNED)")
                .fetch_one(server.admin().await?)
                .await?;
            let max = u32::try_from(max).map_err(|_| Error::Config("unexpected server setting"))?;
            // MySQL keeps one extra connection for administrators on top of `max_connections`,
            // so every one of them is available to the application.
            Ok(Some((max, max)))
        })
    }

    fn applied_versions<'a>(
        pool: &'a MySqlPool,
        migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<HashSet<i64>>> {
        Box::pin(async move {
            let exists: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM information_schema.tables \
                 WHERE table_schema = DATABASE() AND table_name = ?",
            )
            .bind(migrator.table_name.as_ref())
            .fetch_one(pool)
            .await?;
            if exists == 0 {
                return Ok(HashSet::new());
            }
            // `table_name` comes from the application's migrator configuration, never from tenant
            // data.
            let versions = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
                "SELECT version FROM {} WHERE success",
                migrator.table_name
            )))
            .fetch_all(pool)
            .await?;
            Ok(versions.into_iter().collect())
        })
    }

    fn run_migrator<'a>(pool: &'a MySqlPool, migrator: &'a Migrator) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Ok(migrator.run(pool).await?) })
    }

    fn apply<'c>(
        conn: &'c mut MySqlConnection,
        _mode: Mode,
        setting: Option<&'c String>,
        _local: bool,
    ) -> BoxFuture<'c, std::result::Result<(), sqlx::Error>> {
        // `USE` lasts for the session: MySQL can't scope it to a transaction. The pool's
        // `after_release` hook switches the connection back to the empty database.
        let database = setting
            .map_or(NO_TENANT_DATABASE, String::as_str)
            .to_owned();
        // `USE` isn't allowed through prepared statements, hence the text protocol.
        let statement = format!("USE {}", quote(&database));
        Box::pin(async move {
            // MySQL resolves table names when a statement is *prepared*, against the database in
            // use then, and sqlx caches prepared statements per connection. A statement prepared
            // for one tenant would keep reading that tenant's tables after `USE other`. So the
            // cache goes whenever the database changes; within a tenant scope it still works.
            conn.clear_cached_statements().await?;
            match sqlx::raw_sql(AssertSqlSafe(statement))
                .execute(&mut *conn)
                .await
            {
                Ok(_) => Ok(()),
                // The tenant's database is missing or off-limits (a tenant not yet provisioned,
                // or being dropped). Failing here would make sqlx reconnect over and over until
                // the acquire timeout, holding a slot of the pool every tenant shares. Stay on
                // the empty database instead: the tenant's queries fail, nobody else waits.
                Err(err) if setting.is_some() && is_missing_database(&err) => {
                    tracing::warn!(
                        database,
                        error = &err as &dyn std::error::Error,
                        "tenant database unavailable; the connection stays on the empty database"
                    );
                    sqlx::raw_sql(AssertSqlSafe(format!("USE {}", quote(NO_TENANT_DATABASE))))
                        .execute(&mut *conn)
                        .await
                        .map(drop)
                }
                Err(err) => Err(err),
            }
        })
    }

    fn release(
        conn: &mut MySqlConnection,
        _mode: Mode,
        check_user_variables: bool,
    ) -> BoxFuture<'_, std::result::Result<bool, sqlx::Error>> {
        Box::pin(async move {
            // Roll back a transaction left open with raw SQL (sqlx rolls back its own), then
            // leave the tenant's database. `USE` isn't transactional on MySQL, so no rollback can
            // bring the tenant back.
            conn.clear_cached_statements().await?;
            let reset = format!("ROLLBACK; USE {}", quote(NO_TENANT_DATABASE));
            // In the same round trip, check the session settings a tenant could change to affect
            // the next one (with `autocommit = 0`, the next tenant's writes would be rolled back
            // here), and count the user variables this session set: MySQL can't unset them (one
            // set to NULL still exists). A connection with either is closed.
            let variables = if check_user_variables {
                COUNT_USER_VARIABLES
            } else {
                "SELECT 0"
            };
            let row = sqlx::raw_sql(AssertSqlSafe(format!(
                "{reset}; SELECT ({SESSION_IS_CLEAN}) AND ({variables}) = 0"
            )))
            .fetch_one(&mut *conn)
            .await?;
            let clean: i64 = sqlx::Row::try_get(&row, 0)?;
            Ok(clean == 1)
        })
    }

    fn schema_setting(schema: &str, _extra_search_path: &[String]) -> String {
        schema.to_owned()
    }

    fn row_level_setting(_tenant: &TenantId) -> Option<String> {
        None
    }

    fn schema_exists<'a>(pool: &'a MySqlPool, schema: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(database_exists(pool, schema))
    }

    fn create_schema<'a>(pool: &'a MySqlPool, schema: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(create(pool, schema))
    }

    fn drop_schema<'a>(pool: &'a MySqlPool, schema: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(drop_db(pool, schema))
    }

    fn migrate_schema<'a>(
        options: &'a MySqlConnectOptions,
        schema: &'a str,
        migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<Vec<i64>>> {
        Box::pin(async move {
            // A one-connection pool on the tenant's database, closed afterwards.
            let pool = MySqlPoolOptions::new()
                .max_connections(1)
                .connect_with(options.clone().database(schema))
                .await?;
            let result = super::migrate(&pool, migrator).await;
            pool.close().await;
            result
        })
    }

    fn fingerprint(conn: &mut MySqlConnection) -> BoxFuture<'_, Result<String>> {
        Self::current_database(conn)
    }
}

impl TenantPoolsBuilder<MySql> {
    /// The server and credentials for administrative statements (`CREATE DATABASE`,
    /// `DROP DATABASE`), as a URL.
    #[must_use]
    pub fn admin_url(mut self, url: &str) -> Self {
        self.server.admin = Some(url.parse());
        self
    }

    /// Same as [`admin_url`](Self::admin_url), with options.
    #[must_use]
    pub fn admin_options(mut self, options: MySqlConnectOptions) -> Self {
        self.server.admin = Some(Ok(options));
        self
    }

    /// The server and credentials for tenant connections. The database is replaced by each
    /// tenant's. Defaults to the admin options; set it to connect tenants with a less privileged
    /// user.
    #[must_use]
    pub fn tenant_options(mut self, options: MySqlConnectOptions) -> Self {
        self.server.tenant = Some(options);
        self
    }
}

impl SchemaPerTenant<MySql> {
    /// Starts configuring a schema-per-tenant pool connecting with `options`. The user needs the
    /// `CREATE` and `DROP` privileges to provision tenants.
    #[must_use]
    pub fn builder(options: MySqlConnectOptions) -> SharedPoolBuilder<MySql, SchemaMarker> {
        SharedPoolBuilder::new(options)
    }
}

impl SharedPoolBuilder<MySql, SchemaMarker> {
    /// Keeps connections that set user variables (`SET @x = ...`) in the pool instead of closing
    /// them. Their variables are then readable by the next tenant to use the connection, so only
    /// call this if no code keeps tenant data in user variables. It also drops the need for
    /// `SELECT` on `performance_schema.user_variables_by_thread`.
    #[must_use]
    pub fn allow_user_variables(mut self) -> Self {
        self.check_user_variables = false;
        self
    }

    /// Makes sure the empty `tenantry_no_tenant` database exists, then connects (one
    /// connection, to validate the settings).
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if `tenantry_no_tenant` has tables: connections without a tenant use
    /// that database, so its tables would be visible to code that forgot the tenant.
    /// [`Error::Config`] if the user can't read `performance_schema.user_variables_by_thread`
    /// (grant `SELECT` on it, or call [`allow_user_variables`](Self::allow_user_variables)).
    /// [`Error::InvalidName`] for a bad prefix, and connection errors (including a missing
    /// `CREATE` privilege when `tenantry_no_tenant` doesn't exist yet).
    pub async fn build(self) -> Result<SchemaPerTenant<MySql>> {
        let mut conn = MySqlConnection::connect_with(&self.options).await?;
        let exists: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.schemata WHERE schema_name = ?",
        )
        .bind(NO_TENANT_DATABASE)
        .fetch_one(&mut conn)
        .await?;
        if exists == 0 {
            sqlx::raw_sql(AssertSqlSafe(format!(
                "CREATE DATABASE IF NOT EXISTS {}",
                quote(NO_TENANT_DATABASE)
            )))
            .execute(&mut conn)
            .await?;
        }
        let tables: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM information_schema.tables WHERE table_schema = ?",
        )
        .bind(NO_TENANT_DATABASE)
        .fetch_one(&mut conn)
        .await?;
        // Probe the check itself: with `performance_schema` off, or not instrumenting this user,
        // the table is readable but empty, and the check would pass every connection. This
        // connection is closed right after, so its variable goes with it.
        let can_check_variables = !self.check_user_variables
            || match sqlx::raw_sql(AssertSqlSafe(format!(
                "SET @tenantry_probe = 1; {COUNT_USER_VARIABLES}"
            )))
            .fetch_one(&mut conn)
            .await
            {
                Ok(row) => sqlx::Row::try_get::<i64, _>(&row, 0).is_ok_and(|n| n >= 1),
                Err(_) => false,
            };
        conn.close().await?;
        if !can_check_variables {
            return Err(Error::Config(
                "the pool's user can't read performance_schema.user_variables_by_thread, or the \
                 Performance Schema is off or doesn't instrument this user; schema per tenant \
                 uses it to close connections that set user variables: grant SELECT on it and \
                 enable it, or call allow_user_variables()",
            ));
        }
        if tables > 0 {
            return Err(Error::Config(
                "the `tenantry_no_tenant` database must stay empty: drop its tables",
            ));
        }
        self.build_schema().await
    }
}
