//! SQLite: a database file per tenant, `{directory}/{name}.sqlite`.
//!
//! There is no server, so there are no shared-pool strategies: a schema-per-tenant or row-level
//! setup has nothing to select a tenant with. Tenant files are opened with
//! `create_if_missing(false)`, so a tenant that was never provisioned fails to connect instead of
//! getting a new, empty database.
//!
//! Like the cross-schema caveat of schema per tenant, this stops code that *forgets* the tenant,
//! not code that names another tenant on purpose: SQL run as one tenant can `ATTACH` another
//! tenant's file by path. To close that, build SQLite without `ATTACH` and have the pools check
//! it (see [`require_attach_disabled`](crate::sqlite::TenantPoolsBuilder::require_attach_disabled)).
//!
//! [`TenantPoolsBuilder`]: crate::TenantPoolsBuilder

use std::collections::HashSet;
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use futures_util::future::BoxFuture;
use sqlx::migrate::Migrator;
use sqlx::sqlite::{SqliteConnectOptions, SqliteConnection, SqliteJournalMode};
use sqlx::{AssertSqlSafe, Connection as _, Sqlite, SqlitePool};
use tenantry::TenantId;

use super::{Backend, Mode, Options};
use crate::error::{Error, Result};
use crate::pools::TenantPoolsBuilder;

/// Where tenant files live.
#[doc(hidden)]
#[derive(Debug)]
pub struct SqliteServer {
    /// Canonical, so it matches what SQLite reports for an open file.
    directory: PathBuf,
    options: SqliteConnectOptions,
    require_attach_disabled: bool,
}

impl SqliteServer {
    fn file(&self, database: &str) -> PathBuf {
        // `database` passed `tenantry::database::object_name`: `[a-z0-9_-]` only, so it can't
        // contain a path separator or `..`.
        self.directory.join(format!("{database}.sqlite"))
    }
}

/// The settings of a [`SqliteServer`].
#[doc(hidden)]
#[derive(Debug, Default)]
pub struct SqliteConfig {
    directory: Option<PathBuf>,
    options: Option<SqliteConnectOptions>,
    require_attach_disabled: bool,
}

/// Whether the SQLite library this process uses was built without `ATTACH`
/// (`SQLITE_MAX_ATTACHED=0`). See
/// [`require_attach_disabled`](crate::sqlite::TenantPoolsBuilder::require_attach_disabled).
///
/// # Errors
///
/// If an in-memory SQLite database can't be opened.
pub async fn attach_is_disabled() -> Result<bool> {
    let mut conn =
        SqliteConnection::connect_with(&SqliteConnectOptions::new().in_memory(true)).await?;
    let disabled: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pragma_compile_options WHERE compile_options = 'MAX_ATTACHED=0')",
    )
    .fetch_one(&mut conn)
    .await?;
    conn.close().await?;
    Ok(disabled)
}

fn io_error(err: io::Error) -> Error {
    Error::Sqlx(sqlx::Error::Io(err))
}

async fn remove_if_exists(path: &Path) -> Result<()> {
    match tokio::fs::remove_file(path).await {
        Err(err) if err.kind() != io::ErrorKind::NotFound => Err(io_error(err)),
        _ => Ok(()),
    }
}

impl super::sealed::Sealed for Sqlite {}

impl Backend for Sqlite {
    const ADMIN_CONNECTIONS: u32 = 0;

    type Server = SqliteServer;
    type ServerConfig = SqliteConfig;
    /// Never built: SQLite has no shared-pool strategy.
    type Setting = ();

    fn server(config: Self::ServerConfig, _acquire_timeout: Duration) -> Result<Self::Server> {
        let directory = config.directory.ok_or(Error::Config(
            "a directory for the tenant databases is required",
        ))?;
        std::fs::create_dir_all(&directory).map_err(io_error)?;
        let directory = directory.canonicalize().map_err(io_error)?;
        let options = config.options.unwrap_or_default();
        Ok(SqliteServer {
            directory,
            options,
            require_attach_disabled: config.require_attach_disabled,
        })
    }

    fn check_server(server: &SqliteServer) -> BoxFuture<'_, Result<()>> {
        Box::pin(async move {
            if server.require_attach_disabled && !attach_is_disabled().await? {
                return Err(Error::Config(
                    "SQLite was built with ATTACH, so one tenant's SQL could open another tenant's \
                     file: build it with LIBSQLITE3_FLAGS=\"-DSQLITE_MAX_ATTACHED=0\" (see \
                     require_attach_disabled)",
                ));
            }
            Ok(())
        })
    }

    fn tenant_options(server: &Self::Server, database: &str) -> Options<Self> {
        server
            .options
            .clone()
            .filename(server.file(database))
            .create_if_missing(false)
    }

    fn expected_database(server: &Self::Server, database: &str) -> String {
        server.file(database).to_string_lossy().into_owned()
    }

    fn current_database(conn: &mut SqliteConnection) -> BoxFuture<'_, Result<String>> {
        Box::pin(async move {
            Ok(
                sqlx::query_scalar("SELECT file FROM pragma_database_list WHERE name = 'main'")
                    .fetch_one(conn)
                    .await?,
            )
        })
    }

    fn create_database<'a>(
        server: &'a Self::Server,
        database: &'a str,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let file = server.file(database);
            // `create_new` is atomic: of two concurrent creates, one gets `AlreadyExists`. SQLite
            // treats the empty file as a new database.
            match tokio::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(&file)
                .await
            {
                Ok(_) => {}
                Err(err) if err.kind() == io::ErrorKind::AlreadyExists => {
                    return Err(Error::AlreadyExists(database.to_owned()));
                }
                Err(err) => return Err(io_error(err)),
            }
            // Write-ahead logging is stored in the file: readers stop blocking the writer.
            let init = async {
                let conn = SqliteConnection::connect_with(
                    &Self::tenant_options(server, database).journal_mode(SqliteJournalMode::Wal),
                )
                .await?;
                conn.close().await?;
                Ok(())
            };
            let result: Result<()> = init.await;
            if result.is_err() {
                let _ = Self::drop_database(server, database).await;
            }
            result
        })
    }

    fn drop_database<'a>(server: &'a Self::Server, database: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            let file = server.file(database);
            // The WAL and shared-memory files first: a crash in between leaves the main file,
            // which is still a valid database, rather than a log without its database.
            for suffix in ["-wal", "-shm", "-journal"] {
                let mut side = file.clone().into_os_string();
                side.push(suffix);
                remove_if_exists(Path::new(&side)).await?;
            }
            remove_if_exists(&file).await
        })
    }

    fn connection_limit(_server: &Self::Server) -> BoxFuture<'_, Result<Option<(u32, u32)>>> {
        Box::pin(async { Ok(None) })
    }

    fn applied_versions<'a>(
        pool: &'a SqlitePool,
        migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<HashSet<i64>>> {
        Box::pin(async move {
            let exists: i64 = sqlx::query_scalar(
                "SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?",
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

    fn run_migrator<'a>(pool: &'a SqlitePool, migrator: &'a Migrator) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { Ok(migrator.run(pool).await?) })
    }

    fn apply<'c>(
        _conn: &'c mut SqliteConnection,
        _mode: Mode,
        _setting: Option<&'c ()>,
        _local: bool,
    ) -> BoxFuture<'c, std::result::Result<(), sqlx::Error>> {
        // Unreachable: no shared pool can be built for SQLite.
        Box::pin(async { Ok(()) })
    }

    fn release(
        _conn: &mut SqliteConnection,
        _mode: Mode,
        _check_user_variables: bool,
    ) -> BoxFuture<'_, std::result::Result<bool, sqlx::Error>> {
        // Unreachable: no shared pool can be built for SQLite.
        Box::pin(async { Ok(true) })
    }

    fn schema_setting(_schema: &str, _extra_search_path: &[String]) {}

    fn row_level_setting(_tenant: &TenantId) -> Option<()> {
        None
    }

    fn schema_exists<'a>(_pool: &'a SqlitePool, _schema: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async { Err(Error::Unsupported("schema-per-tenant on SQLite")) })
    }

    fn create_schema<'a>(_pool: &'a SqlitePool, _schema: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(Error::Unsupported("schema-per-tenant on SQLite")) })
    }

    fn drop_schema<'a>(_pool: &'a SqlitePool, _schema: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async { Err(Error::Unsupported("schema-per-tenant on SQLite")) })
    }

    fn migrate_schema<'a>(
        _options: &'a SqliteConnectOptions,
        _schema: &'a str,
        _migrator: &'a Migrator,
    ) -> BoxFuture<'a, Result<Vec<i64>>> {
        Box::pin(async { Err(Error::Unsupported("schema-per-tenant on SQLite")) })
    }

    fn fingerprint(conn: &mut SqliteConnection) -> BoxFuture<'_, Result<String>> {
        Self::current_database(conn)
    }
}

impl TenantPoolsBuilder<Sqlite> {
    /// The directory holding one `{name}.sqlite` file per tenant. Created if missing. Required.
    #[must_use]
    pub fn directory(mut self, directory: impl Into<PathBuf>) -> Self {
        self.server.directory = Some(directory.into());
        self
    }

    /// Options for tenant connections (busy timeout, pragmas, ...). The file name is replaced by
    /// each tenant's, and `create_if_missing` is always off.
    #[must_use]
    pub fn tenant_options(mut self, options: SqliteConnectOptions) -> Self {
        self.server.options = Some(options);
        self
    }

    /// Refuses to open tenant databases unless SQLite was built without `ATTACH`.
    ///
    /// Each tenant has its own file, but SQL run as one tenant can still `ATTACH` another
    /// tenant's file by path. SQLite can't switch `ATTACH` off at run time through sqlx, but it
    /// can be compiled without it. sqlx builds SQLite from source, so set this when building
    /// (in `.cargo/config.toml`'s `[env]`, or your CI and Dockerfile):
    ///
    /// ```text
    /// LIBSQLITE3_FLAGS="-DSQLITE_MAX_ATTACHED=0"
    /// ```
    ///
    /// The setting applies to the whole process: nothing in it can attach a database. With this
    /// option, the first tenant pool checks the setting, and fails with
    /// [`Error::Config`](crate::Error::Config) if `ATTACH` is still available, so a build without
    /// the flag can't ship by mistake. See also [`attach_is_disabled`](crate::sqlite::attach_is_disabled).
    #[must_use]
    pub fn require_attach_disabled(mut self) -> Self {
        self.server.require_attach_disabled = true;
        self
    }
}
