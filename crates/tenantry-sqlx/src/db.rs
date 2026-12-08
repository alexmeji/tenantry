//! [`Isolation`], the three strategies, and [`TenantDb`], the handle application code uses.

use std::fmt;
use std::marker::PhantomData;
use std::ops::{Deref, DerefMut};
use std::sync::Arc;

use sqlx::migrate::Migrator;
use sqlx::pool::PoolConnection;
use sqlx::{Pool, Transaction};
use tenantry::database::{TenantWithDatabase, object_name};
use tenantry::{Bootstrapper, BoxError, ContextBuilder, TenancyError, TenantId};
use tokio::sync::OnceCell;

use crate::backend::{Backend, Mode};
use crate::error::{Error, Result};
use crate::pools::{PoolLease, TenantPools};
use crate::shared::{RowLevel, SchemaPerTenant, SharedPool, TenantPermit};

/// How tenants' data is kept apart.
///
/// | Strategy | Where a tenant's data lives | What keeps it apart | Engines |
/// |---|---|---|---|
/// | [`Database`](Isolation::Database) | its own database | separate connections per database | PostgreSQL, MySQL, SQLite (a file each) |
/// | [`Schema`](Isolation::Schema) | its own schema on one server | each connection's `search_path` (PostgreSQL) or `USE` (MySQL) | PostgreSQL, MySQL |
/// | [`RowLevel`](Isolation::RowLevel) | shared tables, a tenant column | Row-Level Security | PostgreSQL |
///
/// Application code doesn't change between them: it asks [`TenantDb`] for a connection, a
/// transaction or a pool, and gets one that can only see the current tenant's data.
#[non_exhaustive]
pub enum Isolation<DB: Backend> {
    /// Database per tenant.
    Database(TenantPools<DB>),
    /// Schema per tenant.
    Schema(SchemaPerTenant<DB>),
    /// Single database, rows tagged with a tenant column.
    RowLevel(RowLevel<DB>),
}

impl<DB: Backend> Clone for Isolation<DB> {
    fn clone(&self) -> Self {
        match self {
            Self::Database(pools) => Self::Database(pools.clone()),
            Self::Schema(schemas) => Self::Schema(schemas.clone()),
            Self::RowLevel(row_level) => Self::RowLevel(row_level.clone()),
        }
    }
}

impl<DB: Backend> fmt::Debug for Isolation<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Database(pools) => f.debug_tuple("Database").field(pools).finish(),
            Self::Schema(schemas) => f.debug_tuple("Schema").field(schemas).finish(),
            Self::RowLevel(row_level) => f.debug_tuple("RowLevel").field(row_level).finish(),
        }
    }
}

impl<DB: Backend> From<TenantPools<DB>> for Isolation<DB> {
    fn from(pools: TenantPools<DB>) -> Self {
        Self::Database(pools)
    }
}

impl<DB: Backend> From<SchemaPerTenant<DB>> for Isolation<DB> {
    fn from(schemas: SchemaPerTenant<DB>) -> Self {
        Self::Schema(schemas)
    }
}

impl<DB: Backend> From<RowLevel<DB>> for Isolation<DB> {
    fn from(row_level: RowLevel<DB>) -> Self {
        Self::RowLevel(row_level)
    }
}

impl<DB: Backend> Isolation<DB> {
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
    pub fn tenant_db<T: TenantWithDatabase + ?Sized>(&self, tenant: &T) -> Result<TenantDb<DB>> {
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
                    setting: DB::schema_setting(&schema, &schemas.extra_search_path),
                    schema: Some(schema),
                }
            }
            Self::RowLevel(row_level) => Target::Shared {
                shared: row_level.shared.clone(),
                mode: Mode::RowLevel,
                setting: DB::row_level_setting(tenant.id())
                    .ok_or(Error::Unsupported("row-level isolation on this database"))?,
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

    /// Creates the storage of a new tenant: its database (`CREATE DATABASE`, or a file with
    /// SQLite) or its schema (`CREATE SCHEMA`). Nothing to do in row-level mode.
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
                if DB::schema_exists(pool, &schema).await? {
                    return Err(Error::AlreadyExists(schema));
                }
                DB::create_schema(pool, &schema).await?;
                tracing::info!(schema, "tenant schema created");
                Ok(())
            }
            Self::RowLevel(_) => Ok(()),
        }
    }

    /// Runs `migrator` on `tenant`'s database or schema and returns the versions it applied.
    ///
    /// In schema mode the migrations run with only the tenant's schema selected, so unqualified
    /// names in migrations (and sqlx's `_sqlx_migrations` table) land in that schema. Refer to
    /// objects in other schemas, such as extensions in `public`, by qualified name.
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
                if !DB::schema_exists(&schemas.shared.pool, &schema).await? {
                    return Err(Error::SchemaMissing(schema));
                }
                DB::migrate_schema(&schemas.options, &schema, migrator).await
            }
            Self::RowLevel(_) => Err(Error::Unsupported("row-level")),
        }
    }

    /// Deletes the storage of `tenant`: drops its database (after draining its pool) or its
    /// schema, with everything in it. **This destroys data.**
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
                DB::drop_schema(&schemas.shared.pool, &schema).await?;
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
pub(crate) fn ambient_setting<DB: Backend>(pool_id: u64) -> Option<DB::Setting> {
    let ctx = tenantry::try_current()?;
    let db = ctx.get::<TenantDb<DB>>().ok()?;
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
pub struct TenantDb<DB: Backend> {
    inner: Arc<DbInner<DB>>,
}

impl<DB: Backend> Clone for TenantDb<DB> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

struct DbInner<DB: Backend> {
    tenant: TenantId,
    target: Target<DB>,
}

enum Target<DB: Backend> {
    Database {
        pools: TenantPools<DB>,
        database: String,
        lease: OnceCell<PoolLease<DB>>,
    },
    Shared {
        shared: SharedPool<DB>,
        mode: Mode,
        setting: DB::Setting,
        /// The schema, in schema mode (for `Debug`).
        schema: Option<String>,
    },
}

impl<DB: Backend> TenantDb<DB> {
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
    pub async fn acquire(&self) -> Result<TenantConnection<DB>> {
        match &self.inner.target {
            Target::Database { .. } => {
                let lease = self.connection_lease().await?;
                Ok(TenantConnection {
                    conn: lease.pool().acquire().await?,
                    _lease: Some(lease),
                    _permit: None,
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
                let permit = self.tenant_permit(shared).await?;
                let mut conn = shared.pool.acquire().await?;
                // Inside this tenant's scope the pool's hooks already applied the setting. In
                // manual mode (no scope, or another tenant's), apply it explicitly.
                if ambient_setting::<DB>(shared.id).as_ref() != Some(setting) {
                    DB::apply(&mut conn, *mode, Some(setting), false).await?;
                }
                Ok(TenantConnection {
                    conn,
                    _lease: None,
                    _permit: permit,
                })
            }
        }
    }

    /// One of this tenant's connection slots, if the shared pool limits them.
    async fn tenant_permit(&self, shared: &SharedPool<DB>) -> Result<Option<TenantPermit>> {
        match &shared.per_tenant {
            Some(limits) => limits.acquire(&self.inner.tenant).await.map(Some),
            None => Ok(None),
        }
    }

    /// Begins a transaction that can only see this tenant's data.
    ///
    /// On PostgreSQL's shared modes the tenant setting is scoped to the transaction
    /// (`SET LOCAL`), so PostgreSQL itself discards it at commit or rollback.
    ///
    /// # Errors
    ///
    /// Connection errors, and [`Error::Exhausted`] if a new tenant pool can't get budget.
    pub async fn begin(&self) -> Result<TenantTransaction<DB>> {
        match &self.inner.target {
            Target::Database { .. } => {
                let lease = self.connection_lease().await?;
                Ok(TenantTransaction {
                    tx: lease.pool().begin().await?,
                    _lease: Some(lease),
                    _permit: None,
                })
            }
            Target::Shared {
                shared,
                mode,
                setting,
                ..
            } => {
                let permit = self.tenant_permit(shared).await?;
                let mut tx = shared.pool.begin().await?;
                // In this tenant's own scope the pool's hook already put the connection in the
                // tenant for the session; setting it again for the transaction would be a
                // second round trip for nothing. Behind a transaction pooler (where hooks never
                // set a tenant) and outside the scope, set it here.
                if shared.transactions_only
                    || ambient_setting::<DB>(shared.id).as_ref() != Some(setting)
                {
                    DB::apply(&mut tx, *mode, Some(setting), true).await?;
                }
                Ok(TenantTransaction {
                    tx,
                    _lease: None,
                    _permit: permit,
                })
            }
        }
    }

    /// A sqlx [`Pool`] for this tenant, for libraries and ORMs that take a pool rather than a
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
    pub async fn pool(&self) -> Result<Pool<DB>> {
        match &self.inner.target {
            Target::Database { .. } => Ok(self.lease().await?.pool().clone()),
            Target::Shared {
                shared, setting, ..
            } => {
                if shared.transactions_only {
                    return Err(Error::TransactionRequired);
                }
                if ambient_setting::<DB>(shared.id).as_ref() != Some(setting) {
                    return Err(TenancyError::NoTenant.into());
                }
                Ok(shared.pool.clone())
            }
        }
    }

    /// The lease a connection or transaction holds: a fresh one with `lease_per_connection`,
    /// otherwise the handle's.
    async fn connection_lease(&self) -> Result<PoolLease<DB>> {
        if let Target::Database {
            pools, database, ..
        } = &self.inner.target
            && pools.leases_per_connection()
        {
            return pools.lease_database(database).await;
        }
        self.lease().await.cloned()
    }

    async fn lease(&self) -> Result<&PoolLease<DB>> {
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

impl<DB: Backend> fmt::Debug for TenantDb<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut s = f.debug_struct("TenantDb");
        s.field("tenant", &self.inner.tenant);
        s.field("backend", &<DB as sqlx::Database>::NAME);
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

/// A connection from [`TenantDb::acquire`]. Dereferences to the engine's connection, such as
/// `PgConnection`.
pub struct TenantConnection<DB: Backend> {
    conn: PoolConnection<DB>,
    _lease: Option<PoolLease<DB>>,
    // Declared after `conn`: the slot frees once the connection is back.
    _permit: Option<TenantPermit>,
}

impl<DB: Backend> Deref for TenantConnection<DB> {
    type Target = DB::Connection;

    fn deref(&self) -> &DB::Connection {
        &self.conn
    }
}

impl<DB: Backend> DerefMut for TenantConnection<DB> {
    fn deref_mut(&mut self) -> &mut DB::Connection {
        &mut self.conn
    }
}

impl<DB: Backend> fmt::Debug for TenantConnection<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantConnection").finish_non_exhaustive()
    }
}

/// A transaction from [`TenantDb::begin`]. Dereferences to the engine's connection; rolled back
/// on drop unless committed.
pub struct TenantTransaction<DB: Backend> {
    tx: Transaction<'static, DB>,
    _lease: Option<PoolLease<DB>>,
    // Declared after `tx`: the slot frees once the connection is back.
    _permit: Option<TenantPermit>,
}

impl<DB: Backend> TenantTransaction<DB> {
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

impl<DB: Backend> Deref for TenantTransaction<DB> {
    type Target = DB::Connection;

    fn deref(&self) -> &DB::Connection {
        &self.tx
    }
}

impl<DB: Backend> DerefMut for TenantTransaction<DB> {
    fn deref_mut(&mut self) -> &mut DB::Connection {
        &mut self.tx
    }
}

impl<DB: Backend> fmt::Debug for TenantTransaction<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantTransaction").finish_non_exhaustive()
    }
}

/// Puts a [`TenantDb`] in every tenant context: automatic mode.
///
/// Cheap: no connection is opened until the application asks for one.
pub struct SqlxBootstrapper<T, DB: Backend> {
    isolation: Isolation<DB>,
    _tenant: PhantomData<fn() -> T>,
}

impl<T, DB: Backend> SqlxBootstrapper<T, DB> {
    /// A bootstrapper for `isolation` (a [`TenantPools`], [`SchemaPerTenant`] or [`RowLevel`]).
    pub fn new(isolation: impl Into<Isolation<DB>>) -> Self {
        Self {
            isolation: isolation.into(),
            _tenant: PhantomData,
        }
    }
}

impl<T, DB: Backend> fmt::Debug for SqlxBootstrapper<T, DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SqlxBootstrapper")
            .field("isolation", &self.isolation.name())
            .finish()
    }
}

impl<T: TenantWithDatabase, DB: Backend> Bootstrapper for SqlxBootstrapper<T, DB> {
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
