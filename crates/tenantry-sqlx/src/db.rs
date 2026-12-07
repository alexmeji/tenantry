//! [`Isolation`], the three strategies, and [`TenantDb`], the handle application code uses.

use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use sqlx::migrate::Migrator;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnection, PgPool, Postgres};
// `AssertSqlSafe` marks SQL built at runtime. Every such string here comes from
// `tenantry_postgres::sql`, which splices only validated, quoted names.
use sqlx::{AssertSqlSafe, Transaction};
use tenantry::{Bootstrapper, BoxError, ContextBuilder, TenancyError, TenantId};
use tenantry_postgres::sql::{self, TenantSetting};
use tenantry_postgres::{TenantWithDatabase, object_name, quote_ident};
use tokio::sync::OnceCell;

use crate::error::{Error, Result};
use crate::pools::{PoolLease, TenantPools};
use crate::shared::{Mode, RowLevel, SchemaPerTenant, SharedPool, apply};

/// How tenants' data is kept apart. Three strategies, on PostgreSQL:
///
/// | Strategy | Where a tenant's data lives | What keeps it apart |
/// |---|---|---|
/// | [`Database`](Isolation::Database) | its own database | separate connections per database |
/// | [`Schema`](Isolation::Schema) | its own schema in one database | each connection's `search_path` |
/// | [`RowLevel`](Isolation::RowLevel) | shared tables, a tenant column | PostgreSQL Row-Level Security |
///
/// Application code doesn't change between them: it asks [`TenantDb`] for a connection, a
/// transaction or a pool, and gets one that can only see the current tenant's data.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum Isolation {
    /// Database per tenant.
    Database(TenantPools),
    /// Schema per tenant.
    Schema(SchemaPerTenant),
    /// Single database, rows tagged with a tenant column.
    RowLevel(RowLevel),
}

impl From<TenantPools> for Isolation {
    fn from(pools: TenantPools) -> Self {
        Self::Database(pools)
    }
}

impl From<SchemaPerTenant> for Isolation {
    fn from(schemas: SchemaPerTenant) -> Self {
        Self::Schema(schemas)
    }
}

impl From<RowLevel> for Isolation {
    fn from(row_level: RowLevel) -> Self {
        Self::RowLevel(row_level)
    }
}

impl Isolation {
    /// The strategy's name: `database-per-tenant`, `schema-per-tenant` or `row-level`.
    #[must_use]
    pub fn name(&self) -> &'static str {
        match self {
            Self::Database(_) => "database-per-tenant",
            Self::Schema(_) => "schema-per-tenant",
            Self::RowLevel(_) => "row-level",
        }
    }

    /// A [`TenantDb`] for `tenant`, without entering its context. For manual mode: code that
    /// works on a tenant it was handed explicitly. No connection is opened until one is needed.
    ///
    /// # Errors
    ///
    /// [`Error::InvalidName`] if the tenant's database or schema name is invalid.
    pub fn tenant_db<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<TenantDb> {
        let target = match self {
            Self::Database(pools) => Target::Database {
                pools: pools.clone(),
                database: pools.database_name(tenant)?,
                lease: OnceCell::new(),
            },
            Self::Schema(schemas) => {
                let schema = object_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                Target::Shared {
                    shared: schemas.shared.clone(),
                    mode: Mode::Schema,
                    setting: TenantSetting::search_path(&schema, &schemas.extra_search_path),
                    schema: Some(schema),
                }
            }
            Self::RowLevel(row_level) => Target::Shared {
                shared: row_level.shared.clone(),
                mode: Mode::RowLevel,
                setting: TenantSetting::tenant_id(tenant.id()),
                schema: None,
            },
        };
        Ok(TenantDb {
            inner: Arc::new(DbInner {
                tenant: tenant.id().clone(),
                target,
            }),
        })
    }

    /// Creates the storage of a new tenant: its database (`CREATE DATABASE`) or its schema
    /// (`CREATE SCHEMA`). Nothing to do in row-level mode.
    ///
    /// # Errors
    ///
    /// [`Error::AlreadyExists`], and database errors.
    pub async fn provision<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<()> {
        match self {
            Self::Database(pools) => pools.create_database(tenant).await.map(drop),
            Self::Schema(schemas) => {
                let schema = object_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                let pool = &schemas.shared.pool;
                let exists: bool = sqlx::query_scalar(sql::SCHEMA_EXISTS)
                    .bind(&schema)
                    .fetch_one(pool)
                    .await?;
                if exists {
                    return Err(Error::AlreadyExists(schema));
                }
                sqlx::query(AssertSqlSafe(sql::create_schema(&schema)))
                    .execute(pool)
                    .await?;
                tracing::info!(schema, "tenant schema created");
                Ok(())
            }
            Self::RowLevel(_) => Ok(()),
        }
    }

    /// Runs `migrator` on `tenant`'s database or schema and returns the versions it applied.
    ///
    /// In schema mode the migrations run with only the tenant's schema on the `search_path`, so
    /// unqualified names in migrations (and sqlx's `_sqlx_migrations` table) land in that schema.
    /// Refer to objects in other schemas, such as extensions in `public`, by qualified name.
    ///
    /// # Errors
    ///
    /// [`Error::Unsupported`] in row-level mode: all tenants share one schema, migrated once with
    /// sqlx directly. [`Error::SchemaMissing`] if the schema wasn't provisioned. Migration and
    /// database errors.
    pub async fn migrate<T: TenantWithDatabase + ?Sized>(
        &self,
        tenant: &T,
        migrator: &Migrator,
    ) -> Result<Vec<i64>> {
        match self {
            Self::Database(pools) => pools.migrate(tenant, migrator).await,
            Self::Schema(schemas) => {
                let schema = object_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                let exists: bool = sqlx::query_scalar(sql::SCHEMA_EXISTS)
                    .bind(&schema)
                    .fetch_one(&schemas.shared.pool)
                    .await?;
                if !exists {
                    return Err(Error::SchemaMissing(schema));
                }
                // A one-connection pool whose only schema is the tenant's, closed afterwards.
                let search_path: Arc<str> = Arc::from(quote_ident(&schema));
                let pool = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .after_connect(move |conn, _| {
                        let setting = TenantSetting::SearchPath(search_path.to_string());
                        Box::pin(
                            async move { apply(conn, Mode::Schema, Some(&setting), false).await },
                        )
                    })
                    .connect_with((*schemas.options).clone())
                    .await?;
                let result = crate::migrate::run(&pool, migrator).await;
                pool.close().await;
                result
            }
            Self::RowLevel(_) => Err(Error::Unsupported("row-level")),
        }
    }

    /// Deletes the storage of `tenant`: drops its database (after draining its pool) or its
    /// schema (`DROP SCHEMA … CASCADE`). **This destroys data.**
    ///
    /// In row-level mode this does nothing: delete the tenant's rows with your own statements, or
    /// with `ON DELETE CASCADE` foreign keys to the tenants table.
    ///
    /// # Errors
    ///
    /// [`Error::Busy`] if a database pool stays in use, and database errors.
    pub async fn deprovision<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<()> {
        match self {
            Self::Database(pools) => pools.drop_database(tenant).await,
            Self::Schema(schemas) => {
                let schema = object_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                sqlx::query(AssertSqlSafe(sql::drop_schema(&schema)))
                    .execute(&schemas.shared.pool)
                    .await?;
                tracing::info!(schema, "tenant schema dropped");
                Ok(())
            }
            Self::RowLevel(_) => Ok(()),
        }
    }
}

/// The setting a shared pool's hooks should apply for the task acquiring a connection: the
/// current tenant's, if the current context holds a [`TenantDb`] for the pool `pool_id`.
///
/// Anything else (no tenant scope, a central scope, a context without a `TenantDb`, or a
/// `TenantDb` for another pool) gives `None`: no tenant.
pub(crate) fn ambient_setting(pool_id: u64) -> Option<TenantSetting> {
    let ctx = tenantry::try_current()?;
    let db = ctx.get::<TenantDb>().ok()?;
    match &db.inner.target {
        Target::Shared {
            shared, setting, ..
        } if shared.id == pool_id => Some(setting.clone()),
        _ => None,
    }
}

/// The current tenant's database, whichever [`Isolation`] strategy is in use.
///
/// Get it with [`TenantDb::current`] inside a tenant scope; the [`SqlxBootstrapper`] puts it in
/// every tenant context. Outside a tenant scope `current` fails: there is no "default" database
/// to fall back to.
///
/// ```no_run
/// # async fn handler() -> Result<(), tenantry_sqlx::Error> {
/// use tenantry_sqlx::TenantDb;
///
/// let db = TenantDb::current()?;
/// let mut conn = db.acquire().await?;
/// let rooms: Vec<(i64, String)> = sqlx::query_as("SELECT id, name FROM rooms")
///     .fetch_all(&mut *conn)
///     .await?;
///
/// let mut tx = db.begin().await?;
/// sqlx::query("INSERT INTO rooms (name) VALUES ($1)").bind("101").execute(&mut *tx).await?;
/// tx.commit().await?;
/// # Ok(()) }
/// ```
///
/// Cheap to clone. In database-per-tenant mode, the tenant's pool can't be evicted while any
/// clone exists.
#[derive(Clone)]
pub struct TenantDb {
    inner: Arc<DbInner>,
}

struct DbInner {
    tenant: TenantId,
    target: Target,
}

enum Target {
    Database {
        pools: TenantPools,
        database: String,
        lease: OnceCell<PoolLease>,
    },
    Shared {
        shared: SharedPool,
        mode: Mode,
        setting: TenantSetting,
        /// The schema, in schema mode (for `Debug`).
        schema: Option<String>,
    },
}

impl TenantDb {
    /// The current tenant's database.
    ///
    /// # Errors
    ///
    /// [`TenancyError::NoTenant`] / [`TenancyError::CentralScope`] outside a tenant scope, and
    /// [`TenancyError::MissingResource`] if no [`SqlxBootstrapper`] is registered.
    pub fn current() -> Result<Self> {
        Ok(tenantry::current()?.get::<Self>()?.clone())
    }

    /// The tenant this handle belongs to.
    #[must_use]
    pub fn tenant_id(&self) -> &TenantId {
        &self.inner.tenant
    }

    /// A connection that can only see this tenant's data.
    ///
    /// Use it as `&mut *conn` wherever sqlx takes an executor. The tenant setting is cleared when
    /// the connection goes back to the pool.
    ///
    /// # Errors
    ///
    /// Connection errors, [`Error::Exhausted`] if a new tenant pool can't get budget, and
    /// [`Error::TransactionRequired`] for shared pools configured with `transaction_pooler()`.
    pub async fn acquire(&self) -> Result<TenantConnection> {
        match &self.inner.target {
            Target::Database { .. } => {
                let lease = self.lease().await?;
                Ok(TenantConnection {
                    conn: lease.pool().acquire().await?,
                    _lease: Some(lease.clone()),
                })
            }
            Target::Shared {
                shared,
                mode,
                setting,
                ..
            } => {
                if shared.transactions_only {
                    return Err(Error::TransactionRequired);
                }
                let mut conn = shared.pool.acquire().await?;
                // Inside this tenant's scope the pool's hooks already applied the setting. In
                // manual mode (no scope, or another tenant's), apply it explicitly.
                if ambient_setting(shared.id).as_ref() != Some(setting) {
                    apply(&mut conn, *mode, Some(setting), false).await?;
                }
                Ok(TenantConnection { conn, _lease: None })
            }
        }
    }

    /// Begins a transaction that can only see this tenant's data.
    ///
    /// In the shared-database modes the tenant setting is scoped to the transaction
    /// (`SET LOCAL`), so PostgreSQL itself discards it at commit or rollback.
    ///
    /// # Errors
    ///
    /// Connection errors, and [`Error::Exhausted`] if a new tenant pool can't get budget.
    pub async fn begin(&self) -> Result<TenantTransaction> {
        match &self.inner.target {
            Target::Database { .. } => {
                let lease = self.lease().await?;
                Ok(TenantTransaction {
                    tx: lease.pool().begin().await?,
                    _lease: Some(lease.clone()),
                })
            }
            Target::Shared {
                shared,
                mode,
                setting,
                ..
            } => {
                let mut tx = shared.pool.begin().await?;
                apply(&mut tx, *mode, Some(setting), true).await?;
                Ok(TenantTransaction { tx, _lease: None })
            }
        }
    }

    /// A [`PgPool`] for this tenant, for libraries and ORMs that take a pool rather than a
    /// connection, such as SeaORM (`SqlxPostgresConnector::from_sqlx_postgres_pool`).
    ///
    /// - **Database per tenant:** the tenant's own pool. It stays open while this `TenantDb` (or
    ///   any clone) exists; don't keep the returned pool beyond that.
    /// - **Schema per tenant and row-level:** the shared, tenant-aware pool. It applies the tenant
    ///   of the *scope it is used in*, so it must be used inside this tenant's scope; this method
    ///   checks that it is called there.
    ///
    /// # Errors
    ///
    /// For shared pools: [`TenancyError::NoTenant`] when not called inside this tenant's scope,
    /// and [`Error::TransactionRequired`] with `transaction_pooler()`. For database per tenant:
    /// [`Error::Exhausted`] and connection errors.
    pub async fn pool(&self) -> Result<PgPool> {
        match &self.inner.target {
            Target::Database { .. } => Ok(self.lease().await?.pool().clone()),
            Target::Shared {
                shared, setting, ..
            } => {
                if shared.transactions_only {
                    return Err(Error::TransactionRequired);
                }
                if ambient_setting(shared.id).as_ref() != Some(setting) {
                    return Err(TenancyError::NoTenant.into());
                }
                Ok(shared.pool.clone())
            }
        }
    }

    async fn lease(&self) -> Result<&PoolLease> {
        let Target::Database {
            pools,
            database,
            lease,
        } = &self.inner.target
        else {
            unreachable!("lease is only called in database mode")
        };
        // Leased once per handle, so a request that queries many times builds or looks up the pool
        // once, and keeps it from eviction until the request ends.
        lease
            .get_or_try_init(|| pools.lease_database(database))
            .await
    }
}

impl fmt::Debug for TenantDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("TenantDb");
        s.field("tenant", &self.inner.tenant);
        match &self.inner.target {
            Target::Database { database, .. } => s.field("database", database),
            Target::Shared {
                schema: Some(schema),
                ..
            } => s.field("schema", schema),
            Target::Shared { .. } => s.field("row_level", &true),
        };
        s.finish()
    }
}

/// A connection from [`TenantDb::acquire`]. Dereferences to [`PgConnection`].
pub struct TenantConnection {
    conn: PoolConnection<Postgres>,
    _lease: Option<PoolLease>,
}

impl Deref for TenantConnection {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.conn
    }
}

impl DerefMut for TenantConnection {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.conn
    }
}

impl fmt::Debug for TenantConnection {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantConnection").finish_non_exhaustive()
    }
}

/// A transaction from [`TenantDb::begin`]. Dereferences to [`PgConnection`]; rolled back on drop
/// unless committed.
pub struct TenantTransaction {
    tx: Transaction<'static, Postgres>,
    _lease: Option<PoolLease>,
}

impl TenantTransaction {
    /// Commits the transaction.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn commit(self) -> Result<()> {
        self.tx.commit().await.map_err(Error::from)
    }

    /// Rolls the transaction back.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn rollback(self) -> Result<()> {
        self.tx.rollback().await.map_err(Error::from)
    }
}

impl Deref for TenantTransaction {
    type Target = PgConnection;

    fn deref(&self) -> &PgConnection {
        &self.tx
    }
}

impl DerefMut for TenantTransaction {
    fn deref_mut(&mut self) -> &mut PgConnection {
        &mut self.tx
    }
}

impl fmt::Debug for TenantTransaction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantTransaction").finish_non_exhaustive()
    }
}

/// Puts a [`TenantDb`] in every tenant context: automatic mode.
///
/// Cheap: no connection is opened until the application asks for one.
pub struct SqlxBootstrapper<T> {
    isolation: Isolation,
    _tenant: PhantomData<fn() -> T>,
}

impl<T> SqlxBootstrapper<T> {
    /// A bootstrapper for `isolation` (a [`TenantPools`], [`SchemaPerTenant`] or [`RowLevel`]).
    pub fn new(isolation: impl Into<Isolation>) -> Self {
        Self {
            isolation: isolation.into(),
            _tenant: PhantomData,
        }
    }
}

impl<T> fmt::Debug for SqlxBootstrapper<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlxBootstrapper")
            .field("isolation", &self.isolation.name())
            .finish()
    }
}

impl<T: TenantWithDatabase> Bootstrapper for SqlxBootstrapper<T> {
    async fn bootstrap(&self, ctx: &mut ContextBuilder) -> Result<(), BoxError> {
        let tenant = ctx.tenant();
        let Some(tenant) = tenant.downcast_ref::<T>() else {
            return Err(TenancyError::TenantTypeMismatch {
                expected: std::any::type_name::<T>(),
                actual: tenant.type_name(),
            }
            .into());
        };
        let db = self.isolation.tenant_db(tenant)?;
        ctx.insert(db);
        Ok(())
    }
}
