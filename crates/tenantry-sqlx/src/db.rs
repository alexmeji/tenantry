//! [`Isolation`], the three strategies, and [`TenantDb`], the handle application code uses.

use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use sqlx::migrate::Migrator;
use sqlx::pool::PoolConnection;
use sqlx::postgres::{PgConnection, PgPool, Postgres};
// `AssertSqlSafe` marks SQL built at runtime. Every such string here splices only identifiers
// that were validated (`database_name`) and then quoted (`quote_ident`).
use sqlx::{AssertSqlSafe, Transaction};
use tenantry::{Bootstrapper, BoxError, ContextBuilder, TenancyError, TenantId};
use tokio::sync::OnceCell;

use crate::error::{Error, Result};
use crate::location::{TenantWithDatabase, database_name, quote_ident};
use crate::pools::{PoolLease, TenantPools};
use crate::rls::TENANT_SETTING;
use crate::shared::{RowLevel, SchemaPerTenant};

/// How tenants' data is kept apart. The three strategies of Laravel tenancy, on PostgreSQL:
///
/// | Strategy | Where a tenant's data lives | What keeps it apart |
/// |---|---|---|
/// | [`Database`](Isolation::Database) | its own database | separate connections per database |
/// | [`Schema`](Isolation::Schema) | its own schema in one database | each connection's `search_path` |
/// | [`RowLevel`](Isolation::RowLevel) | shared tables, a tenant column | PostgreSQL Row-Level Security |
///
/// Application code doesn't change between them: it asks [`TenantDb`] for a connection and gets
/// one that can only see the current tenant's data.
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
    fn name(&self) -> &'static str {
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
    /// [`Error::InvalidDatabaseName`] if the tenant's database or schema name is invalid.
    pub fn tenant_db<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<TenantDb> {
        let target = match self {
            Self::Database(pools) => Target::Database {
                pools: pools.clone(),
                database: pools.database_name(tenant)?,
                lease: OnceCell::new(),
            },
            Self::Schema(schemas) => {
                let schema = database_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                Target::Schema {
                    pool: schemas.pool.clone(),
                    search_path: schemas.search_path(&schema),
                    schema,
                    transactions_only: schemas.transactions_only,
                }
            }
            Self::RowLevel(row_level) => Target::RowLevel {
                pool: row_level.pool.clone(),
                transactions_only: row_level.transactions_only,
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
                let schema = database_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
                )
                .bind(&schema)
                .fetch_one(&schemas.pool)
                .await?;
                if exists {
                    return Err(Error::AlreadyExists(schema));
                }
                sqlx::query(AssertSqlSafe(format!(
                    "CREATE SCHEMA {}",
                    quote_ident(&schema)
                )))
                .execute(&schemas.pool)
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
                let schema = database_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                let exists: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_namespace WHERE nspname = $1)",
                )
                .bind(&schema)
                .fetch_one(&schemas.pool)
                .await?;
                if !exists {
                    return Err(Error::SchemaMissing(schema));
                }
                // A one-connection pool whose only schema is the tenant's, closed afterwards.
                let search_path: Arc<str> = Arc::from(quote_ident(&schema));
                let pool = sqlx::postgres::PgPoolOptions::new()
                    .max_connections(1)
                    .after_connect(move |conn, _| {
                        let search_path = Arc::clone(&search_path);
                        Box::pin(async move {
                            sqlx::query("SELECT set_config('search_path', $1, false)")
                                .bind(&*search_path)
                                .execute(&mut *conn)
                                .await?;
                            Ok(())
                        })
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
                let schema = database_name(&schemas.prefix, tenant.id(), &tenant.database())?;
                sqlx::query(AssertSqlSafe(format!(
                    "DROP SCHEMA IF EXISTS {} CASCADE",
                    quote_ident(&schema)
                )))
                .execute(&schemas.pool)
                .await?;
                tracing::info!(schema, "tenant schema dropped");
                Ok(())
            }
            Self::RowLevel(_) => Ok(()),
        }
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
    Schema {
        pool: PgPool,
        schema: String,
        search_path: String,
        transactions_only: bool,
    },
    RowLevel {
        pool: PgPool,
        transactions_only: bool,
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
        if let Target::Schema {
            transactions_only: true,
            ..
        }
        | Target::RowLevel {
            transactions_only: true,
            ..
        } = &self.inner.target
        {
            return Err(Error::TransactionRequired);
        }
        let (conn, lease) = match &self.inner.target {
            Target::Database { .. } => {
                let lease = self.lease().await?;
                (lease.pool().acquire().await?, Some(lease.clone()))
            }
            Target::Schema {
                pool, search_path, ..
            } => {
                let mut conn = pool.acquire().await?;
                set(&mut conn, "search_path", search_path, false).await?;
                (conn, None)
            }
            Target::RowLevel { pool, .. } => {
                let mut conn = pool.acquire().await?;
                set(&mut conn, TENANT_SETTING, self.inner.tenant.as_str(), false).await?;
                (conn, None)
            }
        };
        Ok(TenantConnection {
            conn,
            _lease: lease,
        })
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
        let (tx, lease) = match &self.inner.target {
            Target::Database { .. } => {
                let lease = self.lease().await?;
                (lease.pool().begin().await?, Some(lease.clone()))
            }
            Target::Schema {
                pool, search_path, ..
            } => {
                let mut tx = pool.begin().await?;
                set(&mut tx, "search_path", search_path, true).await?;
                (tx, None)
            }
            Target::RowLevel { pool, .. } => {
                let mut tx = pool.begin().await?;
                set(&mut tx, TENANT_SETTING, self.inner.tenant.as_str(), true).await?;
                (tx, None)
            }
        };
        Ok(TenantTransaction { tx, _lease: lease })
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

async fn set(conn: &mut PgConnection, setting: &str, value: &str, local: bool) -> Result<()> {
    // Bind parameters, not string formatting: the value never becomes SQL.
    sqlx::query("SELECT set_config($1, $2, $3)")
        .bind(setting)
        .bind(value)
        .bind(local)
        .execute(conn)
        .await?;
    Ok(())
}

impl fmt::Debug for TenantDb {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("TenantDb");
        s.field("tenant", &self.inner.tenant);
        match &self.inner.target {
            Target::Database { database, .. } => s.field("database", database),
            Target::Schema { schema, .. } => s.field("schema", schema),
            Target::RowLevel { .. } => s.field("row_level", &true),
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
