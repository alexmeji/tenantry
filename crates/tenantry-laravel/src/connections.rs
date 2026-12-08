//! [`TenantConnections`]: one Laravel database connection per tenant, under a global connection
//! budget.

use std::collections::HashMap;
use std::fmt;
use std::pin::pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use laravel::config::database::ConnectionConfig;
use laravel::db::sqlx::AssertSqlSafe;
use laravel::db::{AnyConnection, AnyTransaction, DatabaseManager, Migrations};
use laravel_database::db::migrations::Migrator;
use tenantry::TenantId;
use tenantry::database::{DatabaseLocation, InvalidName, object_name, validate_prefix};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};

use crate::Error;

tokio::task_local! {
    /// The tenant whose connection [`TenantConnections::scope`] made the default.
    static CONNECTION_TENANT: TenantId;
    /// The tenant [`TenantConnections::run`] is switching to.
    static SWITCHING_TO: TenantId;
}

/// Whether a tenant scope for `id` may start here: refused inside another tenant's connection
/// scope, unless [`TenantConnections::run`] is switching to `id`. Otherwise `id`'s code would run
/// on the other tenant's default connection.
pub(crate) fn may_initialize(id: &TenantId) -> Result<(), &'static str> {
    let Ok(outer) = CONNECTION_TENANT.try_with(Clone::clone) else {
        return Ok(());
    };
    if &outer == id || SWITCHING_TO.try_with(|to| to == id).unwrap_or(false) {
        return Ok(());
    }
    Err(
        "another tenant's connection is the default connection here: switch tenants with \
         `TenantConnections::run`, not `Tenancy::run`",
    )
}

/// The prefix of the connection names this crate registers: tenant `acme` gets
/// `tenantry:acme`.
pub const CONNECTION_PREFIX: &str = "tenantry:";

/// The connection for provisioning and migration locks, with the base options. `#` can't appear
/// in a tenant id, so no tenant's connection can have this name.
const ADMIN_CONNECTION: &str = "tenantry#admin";

/// The short-lived connection [`TenantConnections::verify_role`] checks the role with.
#[cfg(feature = "postgres")]
const ROLE_CHECK_CONNECTION: &str = "tenantry#role-check";

/// How each tenant's connection reaches its data.
#[derive(Clone)]
#[allow(clippy::enum_variant_names)] // With only the `postgres` feature, every variant is `Pg*`.
#[allow(clippy::large_enum_variant)] // Built once per application.
enum Strategy {
    /// A database per tenant, `{prefix}{id}`, on the server of the base options.
    #[cfg(feature = "postgres")]
    PgDatabase {
        base: laravel::db::sqlx::postgres::PgConnectOptions,
        prefix: String,
    },
    /// A database per tenant, `{prefix}{id}`, on the server of the base options.
    #[cfg(feature = "mysql")]
    MySqlDatabase {
        base: laravel::db::sqlx::mysql::MySqlConnectOptions,
        prefix: String,
    },
    /// A database file per tenant, `{directory}/{prefix}{id}.sqlite`.
    #[cfg(feature = "sqlite")]
    SqliteFile {
        directory: std::path::PathBuf,
        prefix: String,
        create: bool,
    },
    /// A schema per tenant, `{prefix}{id}`, through the `search_path` startup parameter.
    #[cfg(feature = "postgres")]
    PgSchema {
        base: laravel::db::sqlx::postgres::PgConnectOptions,
        prefix: String,
        extra: Vec<String>,
    },
    /// Shared tables under Row-Level Security policies on `tenantry.tenant_id`, set as a startup
    /// parameter.
    #[cfg(feature = "postgres")]
    PgRowLevel {
        base: laravel::db::sqlx::postgres::PgConnectOptions,
    },
}

impl Strategy {
    const fn name(&self) -> &'static str {
        match self {
            #[cfg(feature = "postgres")]
            Self::PgDatabase { .. } => "postgres_database",
            #[cfg(feature = "mysql")]
            Self::MySqlDatabase { .. } => "mysql_database",
            #[cfg(feature = "sqlite")]
            Self::SqliteFile { .. } => "sqlite_file",
            #[cfg(feature = "postgres")]
            Self::PgSchema { .. } => "postgres_schema",
            #[cfg(feature = "postgres")]
            Self::PgRowLevel { .. } => "postgres_row_level",
        }
    }

    /// The connection for tenant `id`. Every tenant-specific part comes from a validated name or
    /// id and goes into typed connect options, never into SQL text.
    fn connection(&self, id: &TenantId) -> Result<ConnectionConfig, InvalidName> {
        Ok(match self {
            #[cfg(feature = "postgres")]
            Self::PgDatabase { base, prefix } => {
                let name = object_name(prefix, id, &DatabaseLocation::Default)?;
                ConnectionConfig::postgres(base.clone().database(&name))
            }
            #[cfg(feature = "mysql")]
            Self::MySqlDatabase { base, prefix } => {
                let name = object_name(prefix, id, &DatabaseLocation::Default)?;
                ConnectionConfig::mysql(base.clone().database(&name))
            }
            #[cfg(feature = "sqlite")]
            Self::SqliteFile {
                directory,
                prefix,
                create,
            } => {
                let name = object_name(prefix, id, &DatabaseLocation::Default)?;
                let options = laravel::db::sqlx::sqlite::SqliteConnectOptions::new()
                    .filename(directory.join(format!("{name}.sqlite")))
                    .create_if_missing(*create)
                    .foreign_keys(true);
                ConnectionConfig::sqlite(options)
            }
            #[cfg(feature = "postgres")]
            Self::PgSchema {
                base,
                prefix,
                extra,
            } => {
                let schema = object_name(prefix, id, &DatabaseLocation::Default)?;
                let setting = tenantry_postgres::sql::TenantSetting::search_path(&schema, extra);
                ConnectionConfig::postgres(
                    base.clone().options([(setting.name(), setting.value())]),
                )
            }
            #[cfg(feature = "postgres")]
            Self::PgRowLevel { base } => {
                let setting = tenantry_postgres::sql::TenantSetting::tenant_id(id);
                ConnectionConfig::postgres(
                    base.clone().options([(setting.name(), setting.value())]),
                )
            }
        })
    }
}

/// One Laravel database connection per tenant, under a global connection budget. Cheap to
/// clone: clones share the connections and the budget.
///
/// Tenant `acme` gets a connection named `tenantry:acme`, registered with
/// [`DatabaseManager::add_connection`] the first time it is needed. Inside
/// [`scope`](Self::scope) (every request through [`TenantConnectionLayer`](crate::TenantConnectionLayer)),
/// it is the default connection, so models, `db::query!` and anything else that uses the default
/// connection reach the tenant's data, and nothing else's.
///
/// # Strategies
///
/// Each tenant's connection is configured when it is registered, through connect options and
/// never through SQL text:
///
/// | Constructor | Isolation |
/// |---|---|
/// | [`postgres_database`](Self::postgres_database), [`mysql_database`](Self::mysql_database) | A database per tenant, `{prefix}{id}` |
/// | [`sqlite_files`](Self::sqlite_files) | A database file per tenant, `{directory}/{prefix}{id}.sqlite` |
/// | [`postgres_schema`](Self::postgres_schema) | A schema per tenant, `{prefix}{id}`, as the `search_path` |
/// | [`postgres_row_level`](Self::postgres_row_level) | Shared tables, Row-Level Security on `tenantry.tenant_id` |
///
/// The schema and row-level strategies set the tenant as a startup parameter of every physical
/// connection of that tenant's pool. A tenant's pool is never used for another tenant, so there
/// is no per-query state to reset.
///
/// # The budget
///
/// Every tenant connection is a pool of up to `per_tenant_max_connections` physical connections.
/// Registering one reserves that many units of `global_max_connections` first; when the budget is
/// full, the least recently used connection that no scope is using is closed and unregistered to
/// make room. If every connection is in use, a new tenant waits up to the acquire timeout and then
/// gets [`Error::Exhausted`]: back-pressure rather than more connections than the database
/// server allows.
///
/// So at most `global_max_connections / per_tenant_max_connections` tenants (20 with the defaults)
/// run scopes at once. Size the two numbers for the tenants you serve concurrently, not for the
/// tenants you have.
///
/// What the budget counts is what this type registers. A handle obtained inside a scope and kept
/// after it ends (stored in a static, or moved into a raw `tokio::spawn` task) keeps its pool open
/// after the connection is unregistered; use [`scope`](Self::scope) in such tasks instead.
#[derive(Clone)]
pub struct TenantConnections {
    inner: Arc<Inner>,
}

struct Inner {
    strategy: Strategy,
    per_tenant: u32,
    global: u32,
    acquire_timeout: Duration,
    budget: Arc<Semaphore>,
    slots: Mutex<HashMap<TenantId, Slot>>,
    released: Notify,
}

struct Slot {
    name: String,
    users: Arc<()>,
    last_used: Instant,
    _permit: OwnedSemaphorePermit,
}

impl fmt::Debug for TenantConnections {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No connect options: they may hold a password.
        f.debug_struct("TenantConnections")
            .field("strategy", &self.inner.strategy.name())
            .field("per_tenant_max_connections", &self.inner.per_tenant)
            .field("global_max_connections", &self.inner.global)
            .field("registered", &self.registered())
            .finish_non_exhaustive()
    }
}

impl TenantConnections {
    /// A database per tenant on a PostgreSQL server: tenant `acme` uses database `{prefix}acme`,
    /// with the credentials and settings of `url`.
    ///
    /// # Errors
    ///
    /// If `url` doesn't parse, or `prefix` isn't `[a-z_][a-z0-9_]*` of at most 32 bytes.
    #[cfg(feature = "postgres")]
    pub fn postgres_database(url: &str, prefix: &str) -> Result<TenantConnectionsBuilder, Error> {
        validate_prefix(prefix)?;
        Ok(TenantConnectionsBuilder::new(Strategy::PgDatabase {
            base: parse(url)?,
            prefix: prefix.to_owned(),
        }))
    }

    /// A database per tenant on a MySQL server: tenant `acme` uses database `{prefix}acme`, with
    /// the credentials and settings of `url`.
    ///
    /// # Errors
    ///
    /// If `url` doesn't parse, or `prefix` isn't `[a-z_][a-z0-9_]*` of at most 32 bytes.
    #[cfg(feature = "mysql")]
    pub fn mysql_database(url: &str, prefix: &str) -> Result<TenantConnectionsBuilder, Error> {
        validate_prefix(prefix)?;
        Ok(TenantConnectionsBuilder::new(Strategy::MySqlDatabase {
            base: parse(url)?,
            prefix: prefix.to_owned(),
        }))
    }

    /// A SQLite database file per tenant: tenant `acme` uses `{directory}/{prefix}acme.sqlite`.
    ///
    /// Missing files are not created unless you call
    /// [`create_missing_files`](TenantConnectionsBuilder::create_missing_files): a typo in a
    /// tenant id should fail, not create an empty database.
    ///
    /// # Errors
    ///
    /// If `prefix` isn't `[a-z_][a-z0-9_]*` of at most 32 bytes.
    #[cfg(feature = "sqlite")]
    pub fn sqlite_files(
        directory: impl Into<std::path::PathBuf>,
        prefix: &str,
    ) -> Result<TenantConnectionsBuilder, Error> {
        validate_prefix(prefix)?;
        // Absolute, so that creating, opening and dropping a tenant's file all use the same path,
        // whatever the working directory and Laravel's base path.
        let directory = std::path::absolute(directory.into()).map_err(Error::Io)?;
        Ok(TenantConnectionsBuilder::new(Strategy::SqliteFile {
            directory,
            prefix: prefix.to_owned(),
            create: false,
        }))
    }

    /// A schema per tenant on PostgreSQL: tenant `acme`'s connections have `search_path` set to
    /// `{prefix}acme` when they open.
    ///
    /// # Errors
    ///
    /// If `url` doesn't parse, or `prefix` isn't `[a-z_][a-z0-9_]*` of at most 32 bytes.
    #[cfg(feature = "postgres")]
    pub fn postgres_schema(url: &str, prefix: &str) -> Result<TenantConnectionsBuilder, Error> {
        validate_prefix(prefix)?;
        Ok(TenantConnectionsBuilder::new(Strategy::PgSchema {
            base: parse(url)?,
            prefix: prefix.to_owned(),
            extra: Vec::new(),
        }))
    }

    /// Shared tables on PostgreSQL, isolated by Row-Level Security policies that read the
    /// `tenantry.tenant_id` setting (see [`tenantry_postgres::rls`]). Tenant `acme`'s connections
    /// have it set to `acme` when they open.
    ///
    /// Policies don't apply to a superuser or a role with `BYPASSRLS`: check the role with
    /// [`verify_role`](Self::verify_role) at startup ([`TenancyServiceProvider`](crate::TenancyServiceProvider)
    /// does).
    ///
    /// # Errors
    ///
    /// If `url` doesn't parse.
    #[cfg(feature = "postgres")]
    pub fn postgres_row_level(url: &str) -> Result<TenantConnectionsBuilder, Error> {
        Ok(TenantConnectionsBuilder::new(Strategy::PgRowLevel {
            base: parse(url)?,
        }))
    }

    /// The connection name of tenant `id`: `tenantry:{id}`.
    #[must_use]
    pub fn connection_name(id: &TenantId) -> String {
        format!("{CONNECTION_PREFIX}{id}")
    }

    /// The number of tenant connections registered now.
    #[must_use]
    pub fn registered(&self) -> usize {
        self.slots().len()
    }

    /// Runs `future` with the current tenant's connection as the default connection.
    ///
    /// Registers the connection first if needed, and keeps it from being evicted until `future`
    /// finishes. Use it wherever tenant work runs outside a request: in a job, a command or a
    /// spawned task, inside [`Tenancy::run`](tenantry::Tenancy::run).
    ///
    /// Must be called inside a Laravel application (a request, a command, a job, a test with an
    /// `Application`).
    ///
    /// # Errors
    ///
    /// [`Error::Tenancy`] outside a tenant scope, [`Error::InvalidName`] if the tenant id doesn't
    /// make a valid name, and [`Error::Exhausted`] if the budget stays full for the acquire
    /// timeout.
    pub async fn scope<F: Future>(&self, future: F) -> Result<F::Output, Error> {
        let id = tenantry::current()?.id().clone();
        let manager = laravel::db::manager();
        let lease = self.lease(&manager, &id).await?;
        let output = CONNECTION_TENANT
            .scope(id, manager.using_connection(lease.name.clone(), future))
            .await;
        drop(lease);
        Ok(output)
    }

    /// Runs `future` as `tenant`, with its connection as the default connection: what
    /// [`Tenancy::run`](tenantry::Tenancy::run) and [`scope`](Self::scope) do together.
    ///
    /// Use it to switch tenants inside a tenant request or job. A bare `Tenancy::run` there would
    /// keep the outer tenant's default connection; with [`guard`](Self::guard) (or a
    /// [`TenantProvisioner`](crate::TenantProvisioner)) registered, it is refused instead.
    ///
    /// # Errors
    ///
    /// The errors of `Tenancy::run` (as [`Error::Tenancy`]) and of [`scope`](Self::scope).
    pub async fn run<S, F>(
        &self,
        tenancy: &tenantry::Tenancy<S>,
        tenant: S::Tenant,
        future: F,
    ) -> Result<F::Output, Error>
    where
        S: tenantry::TenantStore,
        F: Future,
    {
        use tenantry::Tenant as _;
        let id = tenant.id().clone();
        SWITCHING_TO
            .scope(id, tenancy.run(tenant, self.scope(future)))
            .await?
    }

    /// A listener that refuses to start a tenant scope inside another tenant's connection scope:
    /// a `Tenancy::run(b, ..)` in a request for tenant `a` would otherwise run `b`'s code on
    /// `a`'s database. Use [`run`](Self::run) to switch tenants. Register it on the `Tenancy`
    /// (a [`TenantProvisioner`](crate::TenantProvisioner) already does this check):
    ///
    /// ```ignore
    /// let tenancy = Tenancy::builder(store).listener(connections.guard()).build();
    /// ```
    #[must_use]
    pub const fn guard(&self) -> ConnectionGuard {
        ConnectionGuard { _private: () }
    }

    /// Unregisters tenant `id`'s connection and closes its pools, for example after the tenant
    /// is deleted. Work in progress on it may finish. Returns whether it was registered.
    ///
    /// Must be called inside a Laravel application.
    pub fn forget(&self, id: &TenantId) -> bool {
        let slot = self.slots().remove(id);
        let Some(slot) = slot else { return false };
        close(&laravel::db::manager(), &slot.name);
        drop(slot);
        self.inner.released.notify_waiters();
        true
    }

    /// Refuses a database role that ignores Row-Level Security: a superuser, or a role with
    /// `BYPASSRLS`. Does nothing for other strategies.
    ///
    /// Opens one connection with the base options and closes it. Must be called inside a Laravel
    /// application.
    ///
    /// # Errors
    ///
    /// [`Error::RoleBypassesRls`], or the connection or query error.
    pub async fn verify_role(&self) -> Result<(), Error> {
        #[cfg(feature = "postgres")]
        if let Strategy::PgRowLevel { base } = &self.inner.strategy {
            const CHECK: &str = ROLE_CHECK_CONNECTION;
            let manager = laravel::db::manager();
            manager.add_connection(CHECK, ConnectionConfig::postgres(base.clone()));
            let bypass = async {
                manager
                    .connection(CHECK)?
                    .query(tenantry_postgres::sql::ROLE_BYPASSES_RLS)
                    .scalar::<bool>()
                    .await
            }
            .await;
            close(&manager, CHECK);
            if bypass.map_err(Error::Laravel)?.unwrap_or(true) {
                return Err(Error::RoleBypassesRls);
            }
        }
        Ok(())
    }

    async fn lease(&self, manager: &DatabaseManager, id: &TenantId) -> Result<Lease, Error> {
        let deadline = tokio::time::Instant::now() + self.inner.acquire_timeout;
        loop {
            // Register interest before looking, so a release between the look and the wait isn't
            // missed.
            let mut released = pin!(self.inner.released.notified());
            released.as_mut().enable();

            if let Some(lease) = self.try_lease(manager, id)? {
                return Ok(lease);
            }
            if tokio::time::timeout_at(deadline, released).await.is_err() {
                tracing::warn!(
                    global_max_connections = self.inner.global,
                    "tenant connection budget exhausted"
                );
                return Err(Error::Exhausted);
            }
        }
    }

    /// One attempt: the existing connection, a new one within the budget, or a new one after
    /// evicting an idle one. `None` if every registered connection is in use.
    fn try_lease(&self, manager: &DatabaseManager, id: &TenantId) -> Result<Option<Lease>, Error> {
        let mut slots = self.slots();
        if let Some(slot) = slots.get_mut(id) {
            slot.last_used = Instant::now();
            return Ok(Some(Lease::new(slot, &self.inner)));
        }
        // Validate before taking budget, so a bad id never evicts anyone.
        let config = self
            .inner
            .strategy
            .connection(id)?
            .max_connections(self.inner.per_tenant);

        let permit = match Arc::clone(&self.inner.budget)
            .try_acquire_many_owned(self.inner.per_tenant)
        {
            Ok(permit) => permit,
            Err(_) => {
                let idle = slots
                    .iter()
                    .filter(|(_, slot)| Arc::strong_count(&slot.users) == 1)
                    .min_by_key(|(_, slot)| slot.last_used)
                    .map(|(id, _)| id.clone());
                let Some(idle) = idle else { return Ok(None) };
                if let Some(evicted) = slots.remove(&idle) {
                    close(manager, &evicted.name);
                    tracing::debug!("evicted an idle tenant connection");
                }
                match Arc::clone(&self.inner.budget).try_acquire_many_owned(self.inner.per_tenant) {
                    Ok(permit) => permit,
                    Err(_) => return Ok(None),
                }
            }
        };

        let name = Self::connection_name(id);
        manager.add_connection(name.clone(), config);
        let slot = slots.entry(id.clone()).or_insert(Slot {
            name,
            users: Arc::new(()),
            last_used: Instant::now(),
            _permit: permit,
        });
        tracing::debug!("registered a tenant connection");
        Ok(Some(Lease::new(slot, &self.inner)))
    }

    /// The name of tenant `id`'s database, schema or file (without `.sqlite`), or `None` for
    /// the row-level strategy, which gives tenants no storage of their own.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidName`] if the id doesn't make a valid name.
    pub fn storage_name(&self, id: &TenantId) -> Result<Option<String>, Error> {
        let prefix = match &self.inner.strategy {
            #[cfg(feature = "postgres")]
            Strategy::PgDatabase { prefix, .. } | Strategy::PgSchema { prefix, .. } => prefix,
            #[cfg(feature = "mysql")]
            Strategy::MySqlDatabase { prefix, .. } => prefix,
            #[cfg(feature = "sqlite")]
            Strategy::SqliteFile { prefix, .. } => prefix,
            #[cfg(feature = "postgres")]
            Strategy::PgRowLevel { .. } => return Ok(None),
        };
        Ok(Some(object_name(prefix, id, &DatabaseLocation::Default)?))
    }

    /// Creates tenant `id`'s database, schema or database file. Returns `false` for the
    /// row-level strategy, which has nothing to create.
    ///
    /// Fails if the storage already exists: a new tenant never adopts data that was already
    /// there. Must be called inside a Laravel application.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidName`], or the error creating the storage.
    pub async fn create_storage(&self, id: &TenantId) -> Result<bool, Error> {
        let Some(name) = self.storage_name(id)? else {
            return Ok(false);
        };
        match &self.inner.strategy {
            #[cfg(feature = "postgres")]
            Strategy::PgDatabase { .. } => {
                self.admin_statement(tenantry_postgres::sql::create_database(&name, None))
                    .await?;
            }
            #[cfg(feature = "postgres")]
            Strategy::PgSchema { .. } => {
                self.admin_statement(tenantry_postgres::sql::create_schema(&name))
                    .await?;
            }
            #[cfg(feature = "mysql")]
            Strategy::MySqlDatabase { .. } => {
                // `name` is `[a-z0-9_][a-z0-9_-]*`: nothing to escape inside backticks.
                self.admin_statement(format!("CREATE DATABASE `{name}`"))
                    .await?;
            }
            #[cfg(feature = "sqlite")]
            Strategy::SqliteFile { directory, .. } => {
                // An empty file is an empty SQLite database. `create_new` refuses an existing one.
                let mut options = std::fs::OpenOptions::new();
                options.write(true).create_new(true);
                // Readable by the application's user only.
                #[cfg(unix)]
                std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
                options
                    .open(directory.join(format!("{name}.sqlite")))
                    .map_err(Error::Io)?;
            }
            #[cfg(feature = "postgres")]
            Strategy::PgRowLevel { .. } => return Ok(false),
        }
        tracing::info!(tenant = %id, "created the tenant's storage");
        Ok(true)
    }

    /// Closes tenant `id`'s connection and drops its database, schema or database file, with
    /// all its data. Does nothing for the row-level strategy, or if the storage doesn't exist.
    ///
    /// Must be called inside a Laravel application.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidName`], or the error dropping the storage.
    pub async fn drop_storage(&self, id: &TenantId) -> Result<(), Error> {
        let Some(name) = self.storage_name(id)? else {
            return Ok(());
        };
        self.forget(id);
        match &self.inner.strategy {
            #[cfg(feature = "postgres")]
            Strategy::PgDatabase { .. } => {
                self.admin_statement(tenantry_postgres::sql::drop_database(&name))
                    .await?;
            }
            #[cfg(feature = "postgres")]
            Strategy::PgSchema { .. } => {
                self.admin_statement(tenantry_postgres::sql::drop_schema(&name))
                    .await?;
            }
            #[cfg(feature = "mysql")]
            Strategy::MySqlDatabase { .. } => {
                self.admin_statement(format!("DROP DATABASE IF EXISTS `{name}`"))
                    .await?;
            }
            #[cfg(feature = "sqlite")]
            Strategy::SqliteFile { directory, .. } => {
                for suffix in ["", "-wal", "-shm", "-journal"] {
                    match std::fs::remove_file(directory.join(format!("{name}.sqlite{suffix}"))) {
                        Ok(()) => {}
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                        Err(err) => return Err(Error::Io(err)),
                    }
                }
            }
            #[cfg(feature = "postgres")]
            Strategy::PgRowLevel { .. } => {}
        }
        tracing::info!(tenant = %id, "dropped the tenant's storage");
        Ok(())
    }

    /// Runs the pending `migrations` on tenant `id`'s connection, as Laravel's `migrate` does on
    /// the default one, and returns the names of the migrations that ran. The tenant's
    /// connection is the default connection while they run, so `db::query!` in a migration
    /// reaches the tenant.
    ///
    /// On PostgreSQL and MySQL, a lock on the database server (`pg_advisory_xact_lock`,
    /// `GET_LOCK`) is held while the tenant migrates, so two application instances never migrate
    /// the same tenant at once. Does nothing for the row-level strategy: its tables are shared,
    /// and migrate with the application's own migrations.
    ///
    /// Must be called inside a Laravel application.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidName`], [`Error::Exhausted`], or the first failing migration's error.
    /// The migrations before it stay applied, as with Laravel's `migrate`.
    pub async fn migrate(
        &self,
        id: &TenantId,
        migrations: &Migrations,
    ) -> Result<Vec<String>, Error> {
        let Some(name) = self.storage_name(id)? else {
            return Ok(Vec::new());
        };
        let manager = laravel::db::manager();
        let lock = self.lock(&name).await?;
        let mut ran = Vec::new();
        // Release the lock on every path; a dropped `MigrationLock` releases it in the background.
        let result = self
            .migrate_locked(&manager, id, &name, migrations, &mut ran)
            .await;
        if let Some(lock) = lock {
            lock.release().await?;
        }
        result?;
        if !ran.is_empty() {
            tracing::info!(tenant = %id, migrations = ran.len(), "migrated the tenant");
        }
        Ok(ran)
    }

    async fn migrate_locked(
        &self,
        manager: &DatabaseManager,
        id: &TenantId,
        name: &str,
        migrations: &Migrations,
        ran: &mut Vec<String>,
    ) -> Result<(), Error> {
        // Never migrate storage that isn't there: with `public` on a schema's search path,
        // PostgreSQL would skip the missing schema and create the tables in `public`, where every
        // later tenant would find and share them.
        if !self.storage_exists(name).await? {
            return Err(Error::StorageMissing(id.clone()));
        }
        // A schema migrates with only itself on the search path, so its `migrations` table and
        // its tables can't be found in, or created in, another schema.
        if let Some(config) = self.migration_connection(name) {
            let connection = format!("{MIGRATION_PREFIX}{id}");
            manager.add_connection(connection.clone(), config.max_connections(1));
            let result = run_migrations(manager, &connection, migrations, ran).await;
            close(manager, &connection);
            return result;
        }
        let lease = self.lease(manager, id).await?;
        run_migrations(manager, &lease.name, migrations, ran).await
    }

    /// The connection a tenant migrates on, when it isn't the tenant's own: for a schema, the
    /// base options with only that schema on the search path.
    #[cfg_attr(not(feature = "postgres"), allow(unused_variables))]
    fn migration_connection(&self, name: &str) -> Option<ConnectionConfig> {
        match &self.inner.strategy {
            #[cfg(feature = "postgres")]
            Strategy::PgSchema { base, .. } => {
                let setting = tenantry_postgres::sql::TenantSetting::search_path::<&str>(name, &[]);
                Some(ConnectionConfig::postgres(
                    base.clone().options([(setting.name(), setting.value())]),
                ))
            }
            #[allow(unreachable_patterns)]
            _ => None,
        }
    }

    /// Whether storage `name` exists.
    async fn storage_exists(&self, name: &str) -> Result<bool, Error> {
        // `name` is `[a-z0-9_][a-z0-9_-]*`: nothing to escape inside quotes.
        let sql: String = match &self.inner.strategy {
            #[cfg(feature = "postgres")]
            Strategy::PgDatabase { .. } => {
                format!("SELECT 1 FROM pg_database WHERE datname = '{name}'")
            }
            #[cfg(feature = "postgres")]
            Strategy::PgSchema { .. } => {
                format!("SELECT 1 FROM pg_namespace WHERE nspname = '{name}'")
            }
            #[cfg(feature = "mysql")]
            Strategy::MySqlDatabase { .. } => {
                format!("SELECT 1 FROM information_schema.schemata WHERE schema_name = '{name}'")
            }
            #[cfg(feature = "sqlite")]
            Strategy::SqliteFile { directory, .. } => {
                return Ok(directory.join(format!("{name}.sqlite")).is_file());
            }
            #[cfg(feature = "postgres")]
            Strategy::PgRowLevel { .. } => return Ok(true),
        };
        #[allow(unreachable_code)]
        Ok(self
            .admin()?
            .query(AssertSqlSafe(sql))
            .scalar::<i32>()
            .await
            .map_err(Error::Laravel)?
            .is_some())
    }

    /// Runs `sql` on the admin connection: the base options, outside any transaction.
    #[cfg(any(feature = "postgres", feature = "mysql"))]
    async fn admin_statement(&self, sql: String) -> Result<(), Error> {
        self.admin()?
            .query(AssertSqlSafe(sql))
            .statement()
            .await
            .map_err(Error::Laravel)?;
        Ok(())
    }

    /// The admin connection, registered on first use in the current application.
    fn admin(&self) -> Result<AnyConnection, Error> {
        let manager = laravel::db::manager();
        if !manager
            .connection_names()
            .iter()
            .any(|name| name == ADMIN_CONNECTION)
        {
            let config = self
                .admin_config()
                .ok_or(Error::Unsupported("an admin connection"))?;
            manager.add_connection(
                ADMIN_CONNECTION,
                config.max_connections(ADMIN_MAX_CONNECTIONS),
            );
        }
        manager.connection(ADMIN_CONNECTION).map_err(Error::Laravel)
    }

    /// The admin connection's configuration: the base options. `None` for SQLite, which has no
    /// server.
    fn admin_config(&self) -> Option<ConnectionConfig> {
        match &self.inner.strategy {
            #[cfg(feature = "postgres")]
            Strategy::PgDatabase { base, .. }
            | Strategy::PgSchema { base, .. }
            | Strategy::PgRowLevel { base } => Some(ConnectionConfig::postgres(base.clone())),
            #[cfg(feature = "mysql")]
            Strategy::MySqlDatabase { base, .. } => Some(ConnectionConfig::mysql(base.clone())),
            #[cfg(feature = "sqlite")]
            Strategy::SqliteFile { .. } => None,
        }
    }

    /// The SQL that takes the migration lock of storage `name`, and the SQL that releases it if
    /// ending the transaction doesn't. `None` for SQLite, which has no server to hold a lock.
    #[cfg_attr(
        not(any(feature = "postgres", feature = "mysql")),
        allow(unused_variables)
    )]
    fn lock_sql(&self, name: &str) -> Option<(String, Option<String>)> {
        // `name` is `[a-z0-9_][a-z0-9_-]*`: nothing to escape inside quotes. MySQL lock names
        // are limited to 64 characters, so it gets a fixed-length digest of the name. A
        // collision only makes two tenants migrate one after the other.
        match &self.inner.strategy {
            #[cfg(feature = "postgres")]
            Strategy::PgDatabase { .. }
            | Strategy::PgSchema { .. }
            | Strategy::PgRowLevel { .. } => Some((
                format!(
                    "SELECT 1::int8 FROM \
                     (SELECT pg_advisory_xact_lock(hashtext('tenantry.migrate.{name}'))) AS locked"
                ),
                None,
            )),
            #[cfg(feature = "mysql")]
            Strategy::MySqlDatabase { .. } => {
                let lock = format!("tenantry.migrate.{:016x}", fnv1a(name));
                Some((
                    format!("SELECT GET_LOCK('{lock}', {LOCK_TIMEOUT_SECS})"),
                    Some(format!("SELECT RELEASE_LOCK('{lock}')")),
                ))
            }
            #[cfg(feature = "sqlite")]
            Strategy::SqliteFile { .. } => None,
        }
    }

    /// Takes the migration lock of storage `name`, on the database server. `None` on SQLite.
    async fn lock(&self, name: &str) -> Result<Option<MigrationLock>, Error> {
        let Some((take, release)) = self.lock_sql(name) else {
            return Ok(None);
        };
        // A transaction keeps the one physical connection that holds the lock until it ends.
        let mut tx = self.admin()?.begin().await.map_err(Error::Laravel)?;
        let taken = tx
            .query(AssertSqlSafe(take))
            .scalar::<i64>()
            .await
            .map_err(Error::Laravel)?;
        let lock = MigrationLock {
            tx: Some(tx),
            release,
        };
        if taken != Some(1) {
            lock.release().await?;
            return Err(Error::Laravel(laravel::Error::msg(format!(
                "another process held the migration lock of `{name}` for {LOCK_TIMEOUT_SECS} seconds"
            ))));
        }
        Ok(Some(lock))
    }

    fn slots(&self) -> std::sync::MutexGuard<'_, HashMap<TenantId, Slot>> {
        self.inner
            .slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// The most connections the admin connection opens: provisioning and migration locks only.
const ADMIN_MAX_CONNECTIONS: u32 = 4;

/// How long a migration waits for another process's lock on the same tenant (MySQL).
#[cfg(feature = "mysql")]
const LOCK_TIMEOUT_SECS: u32 = 600;
#[cfg(not(feature = "mysql"))]
const LOCK_TIMEOUT_SECS: u32 = 0;

/// The prefix of the short-lived connections tenants migrate on (schemas only).
const MIGRATION_PREFIX: &str = "tenantry#migrate:";

/// 64-bit FNV-1a: a stable digest for lock names.
#[cfg(feature = "mysql")]
fn fnv1a(text: &str) -> u64 {
    text.bytes().fold(0xcbf2_9ce4_8422_2325, |hash, byte| {
        (hash ^ u64::from(byte)).wrapping_mul(0x0100_0000_01b3)
    })
}

async fn run_migrations(
    manager: &DatabaseManager,
    connection: &str,
    migrations: &Migrations,
    ran: &mut Vec<String>,
) -> Result<(), Error> {
    manager
        .using_connection(connection.to_owned(), async {
            let migrator = Migrator {
                connection: manager.connection(connection)?,
                migrations,
            };
            migrator.migrate(|name| ran.push(name.to_owned())).await
        })
        .await
        .map(drop)
        .map_err(Error::Laravel)
}

/// A held migration lock. Released by [`release`](Self::release); if dropped instead (a
/// cancelled migration), released on a background task. PostgreSQL's lock also ends with the
/// transaction; MySQL's lasts as long as the session, so it must be released explicitly.
struct MigrationLock {
    tx: Option<AnyTransaction<'static>>,
    release: Option<String>,
}

impl MigrationLock {
    async fn release(mut self) -> Result<(), Error> {
        let mut tx = self
            .tx
            .take()
            .unwrap_or_else(|| unreachable!("released twice"));
        if let Some(release) = self.release.take() {
            tx.query(AssertSqlSafe(release))
                .select()
                .await
                .map_err(Error::Laravel)?;
        }
        tx.commit().await.map_err(Error::Laravel)
    }
}

impl Drop for MigrationLock {
    fn drop(&mut self) {
        let Some(mut tx) = self.tx.take() else { return };
        let release = self.release.take();
        laravel::task::spawn(async move {
            if let Some(release) = release {
                let _ = tx.query(AssertSqlSafe(release)).select().await;
            }
            let _ = tx.commit().await;
        });
    }
}

/// See [`TenantConnections::guard`].
#[derive(Debug, Clone, Copy)]
pub struct ConnectionGuard {
    _private: (),
}

impl tenantry::Listener for ConnectionGuard {
    async fn handle(&self, event: &tenantry::TenancyEvent<'_>) -> Result<(), tenantry::BoxError> {
        if let tenantry::TenancyEvent::Initializing { .. } = event {
            may_initialize(event.tenant_id())?;
        }
        Ok(())
    }
}

/// Closes a connection's pools and unregisters it. Handles still in use keep working until they
/// return their connections.
fn close(manager: &DatabaseManager, name: &str) {
    manager.disconnect(name);
    manager.remove_connection(name);
}

/// Keeps a tenant connection from being evicted while it lives.
struct Lease {
    name: String,
    users: Option<Arc<()>>,
    inner: Arc<Inner>,
}

impl Lease {
    fn new(slot: &Slot, inner: &Arc<Inner>) -> Self {
        Self {
            name: slot.name.clone(),
            users: Some(Arc::clone(&slot.users)),
            inner: Arc::clone(inner),
        }
    }
}

impl Drop for Lease {
    fn drop(&mut self) {
        drop(self.users.take());
        self.inner.released.notify_waiters();
    }
}

#[cfg(any(feature = "postgres", feature = "mysql"))]
fn parse<O>(url: &str) -> Result<O, Error>
where
    O: std::str::FromStr<Err = laravel::db::sqlx::Error>,
{
    // The error text could echo the URL, password included.
    url.parse().map_err(|_| Error::InvalidUrl)
}

/// Configures [`TenantConnections`].
pub struct TenantConnectionsBuilder {
    strategy: Strategy,
    per_tenant: u32,
    global: u32,
    acquire_timeout: Duration,
}

impl fmt::Debug for TenantConnectionsBuilder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantConnectionsBuilder")
            .field("strategy", &self.strategy.name())
            .field("per_tenant_max_connections", &self.per_tenant)
            .field("global_max_connections", &self.global)
            .finish_non_exhaustive()
    }
}

impl TenantConnectionsBuilder {
    const fn new(strategy: Strategy) -> Self {
        Self {
            strategy,
            per_tenant: 5,
            global: 100,
            acquire_timeout: Duration::from_secs(5),
        }
    }

    /// The most connections all tenant connections may have open together (default 100). Keep
    /// it, times the number of application instances, under the database server's limit.
    #[must_use]
    pub fn global_max_connections(mut self, max: u32) -> Self {
        self.global = max.max(1);
        self
    }

    /// The most connections one tenant's pool opens (default 5).
    #[must_use]
    pub fn per_tenant_max_connections(mut self, max: u32) -> Self {
        self.per_tenant = max.max(1);
        self
    }

    /// How long a scope waits for room in the budget before [`Error::Exhausted`] (default 5
    /// seconds).
    #[must_use]
    pub const fn acquire_timeout(mut self, timeout: Duration) -> Self {
        self.acquire_timeout = timeout;
        self
    }

    /// Schemas searched after the tenant's, such as `public` for shared extensions. Schema
    /// strategy only.
    ///
    /// # Errors
    ///
    /// If a name isn't `[a-z0-9_][a-z0-9_-]*` of at most 63 bytes.
    #[cfg(feature = "postgres")]
    pub fn extra_search_path<I, S>(mut self, schemas: I) -> Result<Self, Error>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        if let Strategy::PgSchema { extra, .. } = &mut self.strategy {
            for schema in schemas {
                let schema = schema.into();
                tenantry::database::validate_name(&schema)?;
                extra.push(schema);
            }
        }
        Ok(self)
    }

    /// Creates a tenant's database file the first time it is opened. SQLite strategy only.
    #[cfg(feature = "sqlite")]
    #[must_use]
    pub const fn create_missing_files(mut self) -> Self {
        #[allow(irrefutable_let_patterns)] // With only the `sqlite` feature, there's one variant.
        if let Strategy::SqliteFile { create, .. } = &mut self.strategy {
            *create = true;
        }
        self
    }

    /// Builds the connections. Nothing is registered or opened until a scope needs it.
    ///
    /// # Errors
    ///
    /// [`Error::Budget`] if `global_max_connections` is smaller than
    /// `per_tenant_max_connections`.
    pub fn build(self) -> Result<TenantConnections, Error> {
        if self.global < self.per_tenant {
            return Err(Error::Budget);
        }
        Ok(TenantConnections {
            inner: Arc::new(Inner {
                strategy: self.strategy,
                per_tenant: self.per_tenant,
                global: self.global,
                acquire_timeout: self.acquire_timeout,
                budget: Arc::new(Semaphore::new(self.global as usize)),
                slots: Mutex::new(HashMap::new()),
                released: Notify::new(),
            }),
        })
    }
}
