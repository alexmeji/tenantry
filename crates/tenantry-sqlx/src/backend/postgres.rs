//! PostgreSQL. The SQL itself lives in `tenantry_postgres::sql`; this executes it.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use futures_util::future::BoxFuture;
use sqlx::migrate::Migrator;
use sqlx::postgres::{PgConnectOptions, PgConnection, PgPoolOptions};
// `AssertSqlSafe` marks SQL built at runtime. Every such string here comes from
// `tenantry_postgres::sql`, which splices only validated, quoted names, or from the
// application's own migrator configuration.
use sqlx::{AssertSqlSafe, PgPool, Postgres};
use tenantry::TenantId;
use tenantry_postgres::quote_ident;
use tenantry_postgres::sql::{self, TenantSetting};

use super::{AdminConfig, AdminServer, Backend, Mode, Options};
use crate::error::{Error, Result};
use crate::pools::TenantPoolsBuilder;
use crate::shared::{RowLevel, RowLevelMarker, SchemaMarker, SchemaPerTenant, SharedPoolBuilder};

impl super::sealed::Sealed for Postgres {}

impl Backend for Postgres {
    const ADMIN_CONNECTIONS: u32 = super::ADMIN_MAX_CONNECTIONS;

    type Server = AdminServer<Postgres>;
    type ServerConfig = AdminConfig<PgConnectOptions>;
    type Setting = TenantSetting;

    fn server(config: Self::ServerConfig, acquire_timeout: Duration) -> Result<Self::Server> {
        let (admin_options, tenant_options, template) = config.into_parts()?;
        Ok(AdminServer {
            admin_options,
            tenant_options,
            admin: tokio::sync::OnceCell::new(),
            acquire_timeout,
            template,
        })
    }

    fn tenant_options(server: &Self::Server, database: &str) -> Options<Self> {
        server.tenant_options.clone().database(database)
    }

    fn expected_database(_server: &Self::Server, database: &str) -> String {
        database.to_owned()
    }

    fn current_database(conn: &mut PgConnection) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move {
            Ok(sqlx::query_scalar(sql::CURRENT_DATABASE)
                .fetch_one(conn)
                .await?)
        })
    }

    fn create_database<'a>(
        server: &'a Self::Server,
        database: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let admin = server.admin().await?;
            let exists: bool = sqlx::query_scalar(sql::DATABASE_EXISTS)
                .bind(database)
                .fetch_one(admin)
                .await?;
            if exists {
                return Err(Error::AlreadyExists(database.to_owned()));
            }
            let ddl = sql::create_database(database, server.template.as_deref());
            sqlx::query(AssertSqlSafe(ddl)).execute(admin).await?;
            Ok(())
        })
    }

    fn drop_database<'a>(server: &'a Self::Server, database: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let admin = server.admin().await?;
            sqlx::query(AssertSqlSafe(sql::drop_database(database)))
                .execute(admin)
                .await?;
            Ok(())
        })
    }

    fn connection_limit(server: &Self::Server) -> BoxFuture<'_, Result<Option<(u32, u32)>>> {
        Box::pin(async move {
            let admin = server.admin().await?;
            let max: String = sqlx::query_scalar(sql::MAX_CONNECTIONS)
                .fetch_one(admin)
                .await?;
            let reserved: String = sqlx::query_scalar(sql::SUPERUSER_RESERVED_CONNECTIONS)
                .fetch_one(admin)
                .await?;
            let parse = |s: String| {
                s.trim()
                    .parse::<u32>()
                    .map_err(|_| Error::Config("unexpected server setting"))
            };
            let max = parse(max)?;
            Ok(Some((max, max.saturating_sub(parse(reserved)?))))
        })
    }

    fn applied_versions<'a>(
        pool: &'a PgPool,
        migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<HashSet<i64>>> {
        Box::pin(async move {
            // Resolved through the `search_path`, so in schema mode it is the tenant schema's table.
            let exists: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
                .bind(migrator.table_name.as_ref())
                .fetch_one(pool)
                .await?;
            if !exists {
                return Ok(HashSet::new());
            }
            // `table_name` comes from the application's migrator configuration, never from tenant
            // data, and may legitimately be schema-qualified or quoted.
            let versions = sqlx::query_scalar::<_, i64>(AssertSqlSafe(format!(
                "SELECT version FROM {} WHERE success",
                migrator.table_name
            )))
            .fetch_all(pool)
            .await?;
            Ok(versions.into_iter().collect())
        })
    }

    fn run_migrator<'a>(pool: &'a PgPool, migrator: &'a Migrator) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Ok(migrator.run(pool).await?) })
    }

    fn apply<'c>(
        conn: &'c mut PgConnection,
        mode: Mode,
        setting: Option<&'c TenantSetting>,
        local: bool,
    ) -> BoxFuture<'c, std::result::Result<(), sqlx::Error>> {
        Box::pin(async move {
            match setting {
                // Bind parameters, not string formatting: the value never becomes SQL.
                Some(setting) => sqlx::query(sql::SET_CONFIG)
                    .bind(setting.name())
                    .bind(setting.value())
                    .bind(local)
                    .execute(conn)
                    .await
                    .map(drop),
                None => {
                    let reset = match mode {
                        Mode::RowLevel => sql::RESET_ROW_LEVEL,
                        Mode::Schema => sql::RESET_SCHEMA,
                    };
                    sqlx::query(reset).execute(conn).await.map(drop)
                }
            }
        })
    }

    fn release(
        conn: &mut PgConnection,
        mode: Mode,
        _check_user_variables: bool,
    ) -> BoxFuture<'_, std::result::Result<bool, sqlx::Error>> {
        Box::pin(async move {
            // A transaction opened with raw SQL (`BEGIN` in a script) is invisible to sqlx, so it
            // is still open here. The reset below would run inside it, and the next tenant's
            // `ROLLBACK` would undo the reset and restore this tenant's setting. Such a
            // connection can't be made clean: close it. Inside a transaction `now()` is fixed at
            // its start, so it differs from the statement's own timestamp.
            let reset = match mode {
                Mode::RowLevel => sql::RELEASE_ROW_LEVEL,
                Mode::Schema => sql::RELEASE_SCHEMA,
            };
            // Through the simple query protocol: there, both timestamps come from the same
            // message. With the extended protocol (prepared statements) they come from different
            // messages and differ even outside a transaction.
            let row = sqlx::raw_sql(reset).fetch_one(&mut *conn).await?;
            let in_transaction: bool = sqlx::Row::try_get(&row, 0)?;
            if in_transaction {
                return Ok(false);
            }
            // Session state the tenant left behind: temporary tables (`pg_temp` comes first in
            // every `search_path` and has no row-level security), held cursors, session settings,
            // advisory locks. `RESET ALL` undoes the no-tenant setting too, so set it again.
            let no_tenant = match mode {
                Mode::RowLevel => sql::RESET_ROW_LEVEL,
                Mode::Schema => sql::RESET_SCHEMA,
            };
            sqlx::raw_sql(AssertSqlSafe(format!(
                "{}; {no_tenant}",
                sql::DISCARD_SESSION_STATE
            )))
            .execute(&mut *conn)
            .await?;
            Ok(true)
        })
    }

    fn schema_setting(schema: &str, extra_search_path: &[String]) -> TenantSetting {
        TenantSetting::search_path(schema, extra_search_path)
    }

    fn row_level_setting(tenant: &TenantId) -> Option<TenantSetting> {
        Some(TenantSetting::tenant_id(tenant))
    }

    fn schema_exists<'a>(pool: &'a PgPool, schema: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            Ok(sqlx::query_scalar(sql::SCHEMA_EXISTS)
                .bind(schema)
                .fetch_one(pool)
                .await?)
        })
    }

    fn create_schema<'a>(pool: &'a PgPool, schema: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sqlx::query(AssertSqlSafe(sql::create_schema(schema)))
                .execute(pool)
                .await?;
            Ok(())
        })
    }

    fn drop_schema<'a>(pool: &'a PgPool, schema: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            sqlx::query(AssertSqlSafe(sql::drop_schema(schema)))
                .execute(pool)
                .await?;
            Ok(())
        })
    }

    fn migrate_schema<'a>(
        options: &'a PgConnectOptions,
        schema: &'a str,
        migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<Vec<i64>>> {
        Box::pin(async move {
            // A one-connection pool whose only schema is the tenant's, closed afterwards, so
            // unqualified names in migrations (and `_sqlx_migrations`) land in that schema.
            let search_path: Arc<str> = Arc::from(quote_ident(schema));
            let pool = PgPoolOptions::new()
                .max_connections(1)
                .after_connect(move |conn, _| {
                    let setting = TenantSetting::SearchPath(search_path.to_string());
                    Box::pin(
                        async move { Self::apply(conn, Mode::Schema, Some(&setting), false).await },
                    )
                })
                .connect_with(options.clone())
                .await?;
            let result = super::migrate(&pool, migrator).await;
            pool.close().await;
            result
        })
    }

    fn fingerprint(conn: &mut PgConnection) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move {
            Ok(sqlx::query_scalar(
                "SELECT current_database() || ' search_path=' || current_setting('search_path') \
                 || ' tenant_id=' || coalesce(current_setting('tenantry.tenant_id', true), '')",
            )
            .fetch_one(conn)
            .await?)
        })
    }
}

impl TenantPoolsBuilder<Postgres> {
    /// The server and credentials for administrative statements (`CREATE DATABASE`,
    /// `DROP DATABASE`), as a URL. The database in the URL is the one the admin pool connects to
    /// (usually `postgres`).
    #[must_use]
    pub fn admin_url(mut self, url: &str) -> Self {
        self.server.admin = Some(url.parse());
        self
    }

    /// Same as [`admin_url`](Self::admin_url), with options.
    #[must_use]
    pub fn admin_options(mut self, options: PgConnectOptions) -> Self {
        self.server.admin = Some(Ok(options));
        self
    }

    /// The server and credentials for tenant connections. The database is replaced by each
    /// tenant's. Defaults to the admin options; set it to connect tenants with a less privileged
    /// role.
    #[must_use]
    pub fn tenant_options(mut self, options: PgConnectOptions) -> Self {
        self.server.tenant = Some(options);
        self
    }

    /// A database to copy when creating tenant databases (`CREATE DATABASE … TEMPLATE …`).
    /// Copying an already-migrated template is much faster than migrating from scratch.
    #[must_use]
    pub fn template_database(mut self, template: &str) -> Self {
        self.server.template = Some(template.to_owned());
        self
    }
}

impl RowLevel<Postgres> {
    /// Starts configuring a row-level pool connecting with `options`.
    #[must_use]
    pub fn builder(options: PgConnectOptions) -> SharedPoolBuilder<Postgres, RowLevelMarker> {
        SharedPoolBuilder::new(options)
    }
}

impl SchemaPerTenant<Postgres> {
    /// Starts configuring a schema-per-tenant pool connecting with `options`.
    #[must_use]
    pub fn builder(options: PgConnectOptions) -> SharedPoolBuilder<Postgres, SchemaMarker> {
        SharedPoolBuilder::new(options)
    }
}

impl<M> SharedPoolBuilder<Postgres, M> {
    /// Connect through a transaction-mode pooler (PgBouncer `pool_mode = transaction`, RDS Proxy,
    /// and similar).
    ///
    /// Such poolers may run consecutive statements of one client connection on different server
    /// connections, so a tenant setting on a bare connection could apply to another tenant's
    /// statements. With this option the pool never puts its connections in a tenant,
    /// [`TenantDb::acquire`](crate::generic::TenantDb::acquire) and
    /// [`TenantDb::pool`](crate::generic::TenantDb::pool) fail with
    /// [`Error::TransactionRequired`], and tenant work goes through
    /// [`TenantDb::begin`](crate::generic::TenantDb::begin), whose setting is local to the
    /// transaction.
    #[must_use]
    pub fn transaction_pooler(mut self) -> Self {
        self.transactions_only = true;
        self
    }
}

impl SharedPoolBuilder<Postgres, RowLevelMarker> {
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
    pub async fn build(self) -> Result<RowLevel<Postgres>> {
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

impl SharedPoolBuilder<Postgres, SchemaMarker> {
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
    /// [`Error::Config`] if a `tenantry_no_tenant` schema exists: connections without a tenant
    /// use it as their `search_path`, counting on it not to exist, so its tables would be visible
    /// to code that forgot the tenant. [`Error::InvalidName`] for a bad prefix or extra schema,
    /// and connection errors.
    pub async fn build(self) -> Result<SchemaPerTenant<Postgres>> {
        let schemas = self.build_schema().await?;
        let exists: bool = sqlx::query_scalar(sql::SCHEMA_EXISTS)
            .bind(sql::NO_TENANT_SCHEMA)
            .fetch_one(schemas.pool())
            .await?;
        if exists {
            schemas.pool().close().await;
            return Err(Error::Config(
                "a `tenantry_no_tenant` schema exists: drop it, connections without a tenant \
                 rely on it not existing",
            ));
        }
        Ok(schemas)
    }
}
