//! Tenant stores in a central database: [`PgTenantStore`], [`MySqlTenantStore`] and
//! [`SqliteTenantStore`].

// For the doc links in the generated types.
#[allow(unused_imports)]
use tenantry::StoreError;

/// The tables [`PgTenantStore`] uses. Idempotent; run it from a central migration or with
/// [`PgTenantStore::setup`].
#[cfg(feature = "postgres")]
pub const SETUP_SQL: &str = tenantry_postgres::sql::STORE_SETUP;

/// The tables [`MySqlTenantStore`] uses. Idempotent; run it from a central migration or with
/// [`MySqlTenantStore::setup`].
#[cfg(feature = "mysql")]
pub const MYSQL_SETUP_SQL: &str = "\
CREATE TABLE IF NOT EXISTS tenants (
    id         VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    data       JSON NOT NULL,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS tenant_domains (
    domain    VARCHAR(253) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    tenant_id VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    INDEX tenant_domains_tenant_id (tenant_id),
    FOREIGN KEY (tenant_id) REFERENCES tenants (id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS tenant_retired_ids (
    id         VARCHAR(63) CHARACTER SET ascii COLLATE ascii_bin PRIMARY KEY,
    deleted_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP
);
";

/// The tables [`SqliteTenantStore`] uses. Idempotent; run it from a migration or with
/// [`SqliteTenantStore::setup`].
#[cfg(feature = "sqlite")]
pub const SQLITE_SETUP_SQL: &str = "\
CREATE TABLE IF NOT EXISTS tenants (
    id         TEXT PRIMARY KEY,
    data       TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE TABLE IF NOT EXISTS tenant_domains (
    domain    TEXT PRIMARY KEY,
    tenant_id TEXT NOT NULL REFERENCES tenants (id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS tenant_domains_tenant_id ON tenant_domains (tenant_id);
CREATE TABLE IF NOT EXISTS tenant_retired_ids (
    id         TEXT PRIMARY KEY,
    deleted_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
);
";

/// Rows read per query by `TenantStore::all`.
const PAGE_SIZE: i64 = 200;

/// The statements of one engine. `{n}` placeholders are already in the engine's syntax.
#[allow(dead_code)]
struct Sql {
    setup: &'static str,
    find: &'static str,
    find_by_domain: &'static str,
    page: &'static str,
    insert: &'static str,
    is_retired: &'static str,
    delete_domains: &'static str,
    delete: &'static str,
    update: &'static str,
    retire: &'static str,
    release: &'static str,
    add_domain: &'static str,
    remove_domain: &'static str,
}

#[cfg(feature = "postgres")]
const POSTGRES: Sql = Sql {
    setup: SETUP_SQL,
    find: "SELECT data FROM tenants WHERE id = $1",
    find_by_domain: "SELECT t.data FROM tenant_domains d JOIN tenants t ON t.id = d.tenant_id \
                     WHERE d.domain = $1",
    page: "SELECT id, data FROM tenants WHERE id > $1 ORDER BY id LIMIT $2",
    insert: "INSERT INTO tenants (id, data) VALUES ($1, $2)",
    is_retired: "SELECT EXISTS (SELECT 1 FROM tenant_retired_ids WHERE id = $1)",
    delete_domains: "DELETE FROM tenant_domains WHERE tenant_id = $1",
    delete: "DELETE FROM tenants WHERE id = $1",
    update: "UPDATE tenants SET data = $1 WHERE id = $2",
    retire: "INSERT INTO tenant_retired_ids (id) VALUES ($1) ON CONFLICT DO NOTHING",
    release: "DELETE FROM tenant_retired_ids WHERE id = $1",
    add_domain: "INSERT INTO tenant_domains (domain, tenant_id) VALUES ($1, $2)",
    remove_domain: "DELETE FROM tenant_domains WHERE domain = $1",
};

#[cfg(feature = "mysql")]
const MYSQL: Sql = Sql {
    setup: MYSQL_SETUP_SQL,
    find: "SELECT data FROM tenants WHERE id = ?",
    find_by_domain: "SELECT t.data FROM tenant_domains d JOIN tenants t ON t.id = d.tenant_id \
                     WHERE d.domain = ?",
    page: "SELECT id, data FROM tenants WHERE id > ? ORDER BY id LIMIT ?",
    insert: "INSERT INTO tenants (id, data) VALUES (?, ?)",
    is_retired: "SELECT EXISTS (SELECT 1 FROM tenant_retired_ids WHERE id = ?)",
    delete_domains: "DELETE FROM tenant_domains WHERE tenant_id = ?",
    delete: "DELETE FROM tenants WHERE id = ?",
    update: "UPDATE tenants SET data = ? WHERE id = ?",
    retire: "INSERT INTO tenant_retired_ids (id) VALUES (?) ON DUPLICATE KEY UPDATE id = id",
    release: "DELETE FROM tenant_retired_ids WHERE id = ?",
    add_domain: "INSERT INTO tenant_domains (domain, tenant_id) VALUES (?, ?)",
    remove_domain: "DELETE FROM tenant_domains WHERE domain = ?",
};

#[cfg(feature = "sqlite")]
const SQLITE: Sql = Sql {
    setup: SQLITE_SETUP_SQL,
    find: "SELECT data FROM tenants WHERE id = ?1",
    find_by_domain: "SELECT t.data FROM tenant_domains d JOIN tenants t ON t.id = d.tenant_id \
                     WHERE d.domain = ?1",
    page: "SELECT id, data FROM tenants WHERE id > ?1 ORDER BY id LIMIT ?2",
    insert: "INSERT INTO tenants (id, data) VALUES (?1, ?2)",
    is_retired: "SELECT EXISTS (SELECT 1 FROM tenant_retired_ids WHERE id = ?1)",
    delete_domains: "DELETE FROM tenant_domains WHERE tenant_id = ?1",
    delete: "DELETE FROM tenants WHERE id = ?1",
    update: "UPDATE tenants SET data = ?1 WHERE id = ?2",
    retire: "INSERT INTO tenant_retired_ids (id) VALUES (?1) ON CONFLICT DO NOTHING",
    release: "DELETE FROM tenant_retired_ids WHERE id = ?1",
    add_domain: "INSERT INTO tenant_domains (domain, tenant_id) VALUES (?1, ?2)",
    remove_domain: "DELETE FROM tenant_domains WHERE domain = ?1",
};

/// Whether `err` is a unique-key violation (a duplicate id or domain).
fn is_unique_violation(err: &sqlx::Error) -> bool {
    matches!(err, sqlx::Error::Database(db) if db.is_unique_violation())
}

/// One store type per engine, with the same code and that engine's SQL.
macro_rules! tenant_store {
    (
        $(#[$meta:meta])*
        $name:ident, $pool:ty, $sql:expr, $engine:literal
    ) => {
        $(#[$meta])*
        ///
        /// The whole tenant is stored as JSON in a `data` column: add fields to your tenant type
        /// without a migration. Domains live in their own table, so a domain lookup is an index
        /// lookup, and a domain belongs to at most one tenant.
        ///
        /// # Deleted ids are not reused
        ///
        /// Deleting a tenant records its id in `tenant_retired_ids`, and inserting a tenant with
        /// that id fails with [`StoreError::Retired`]. A new tenant with an old id would otherwise
        /// inherit whatever is still keyed by it: with row-level isolation, the old tenant's rows,
        /// and anywhere else, cache entries, files or audit logs. Once the old tenant's data is
        /// gone, [`release_id`](Self::release_id) makes the id available again;
        /// [`allow_id_reuse`](Self::allow_id_reuse) turns the check off.
        pub struct $name<T> {
            pool: $pool,
            reuse_ids: bool,
            _tenant: std::marker::PhantomData<fn() -> T>,
        }

        impl<T> Clone for $name<T> {
            fn clone(&self) -> Self {
                Self {
                    pool: self.pool.clone(),
                    reuse_ids: self.reuse_ids,
                    _tenant: std::marker::PhantomData,
                }
            }
        }

        impl<T> std::fmt::Debug for $name<T> {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                f.debug_struct(stringify!($name))
                    .field("reuse_ids", &self.reuse_ids)
                    .finish_non_exhaustive()
            }
        }

        impl<T> $name<T>
        where
            T: tenantry::Tenant + serde::Serialize + serde::de::DeserializeOwned + Unpin,
        {
            #[doc = concat!("A store on `pool`, a pool to the central ", $engine, " database.")]
            #[must_use]
            pub fn new(pool: $pool) -> Self {
                Self {
                    pool,
                    reuse_ids: false,
                    _tenant: std::marker::PhantomData,
                }
            }

            /// Lets a new tenant take the id of a deleted one. Only safe when deleting a tenant
            /// also deletes everything keyed by its id: database or schema isolation with
            /// `deprovision_on_delete`, and no other data keyed by tenant id.
            #[must_use]
            pub fn allow_id_reuse(mut self) -> Self {
                self.reuse_ids = true;
                self
            }

            /// Creates the tables if they don't exist.
            ///
            /// # Errors
            ///
            /// Database errors.
            pub async fn setup(&self) -> Result<(), sqlx::Error> {
                sqlx::raw_sql($sql.setup).execute(&self.pool).await?;
                Ok(())
            }

            /// Makes a deleted tenant's id available again. Call it once the old tenant's data is
            /// gone. Returns whether the id was retired.
            ///
            /// # Errors
            ///
            /// Backend errors.
            pub async fn release_id(
                &self,
                id: &tenantry::TenantId,
            ) -> Result<bool, tenantry::StoreError> {
                let result = sqlx::query($sql.release)
                    .bind(id.as_str())
                    .execute(&self.pool)
                    .await
                    .map_err(tenantry::StoreError::backend)?;
                Ok(result.rows_affected() > 0)
            }

            /// Points `domain` at the tenant `id`. Domains are stored lowercase.
            ///
            /// # Errors
            ///
            /// [`StoreError::AlreadyExists`] if the domain already belongs to a tenant, and backend
            /// errors (including a tenant that doesn't exist).
            pub async fn add_domain(
                &self,
                domain: &str,
                id: &tenantry::TenantId,
            ) -> Result<(), tenantry::StoreError> {
                match sqlx::query($sql.add_domain)
                    .bind(domain.to_ascii_lowercase())
                    .bind(id.as_str())
                    .execute(&self.pool)
                    .await
                {
                    Ok(_) => Ok(()),
                    Err(err) if is_unique_violation(&err) => {
                        Err(tenantry::StoreError::AlreadyExists(id.clone()))
                    }
                    Err(err) => Err(tenantry::StoreError::backend(err)),
                }
            }

            /// Removes `domain`. Returns whether it existed.
            ///
            /// # Errors
            ///
            /// Backend errors.
            pub async fn remove_domain(&self, domain: &str) -> Result<bool, tenantry::StoreError> {
                let result = sqlx::query($sql.remove_domain)
                    .bind(domain.to_ascii_lowercase())
                    .execute(&self.pool)
                    .await
                    .map_err(tenantry::StoreError::backend)?;
                Ok(result.rows_affected() > 0)
            }
        }

        impl<T> tenantry::TenantStore for $name<T>
        where
            T: tenantry::Tenant + serde::Serialize + serde::de::DeserializeOwned + Unpin,
        {
            type Tenant = T;

            async fn find(&self, id: &tenantry::TenantId) -> Result<Option<T>, tenantry::StoreError> {
                let row: Option<sqlx::types::Json<T>> = sqlx::query_scalar($sql.find)
                    .bind(id.as_str())
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(tenantry::StoreError::backend)?;
                Ok(row.map(|sqlx::types::Json(t)| t))
            }

            async fn find_by_domain(&self, domain: &str) -> Result<Option<T>, tenantry::StoreError> {
                let row: Option<sqlx::types::Json<T>> = sqlx::query_scalar($sql.find_by_domain)
                    .bind(domain.to_ascii_lowercase())
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(tenantry::StoreError::backend)?;
                Ok(row.map(|sqlx::types::Json(t)| t))
            }

            fn all(
                &self,
            ) -> impl futures_core::Stream<Item = Result<T, tenantry::StoreError>> + Send + '_ {
                // Keyset pagination (`WHERE id > last`), so a fleet of any size is read in
                // constant memory and tenants created during the walk don't shift pages.
                let pages = futures_util::stream::try_unfold(
                    Some(String::new()),
                    move |after| async move {
                        let Some(after) = after else { return Ok(None) };
                        let rows: Vec<(String, sqlx::types::Json<T>)> = sqlx::query_as($sql.page)
                            .bind(&after)
                            .bind(PAGE_SIZE)
                            .fetch_all(&self.pool)
                            .await
                            .map_err(tenantry::StoreError::backend)?;
                        let full = rows.len() >= usize::try_from(PAGE_SIZE).unwrap_or(usize::MAX);
                        let next = if full {
                            rows.last().map(|(id, _)| id.clone())
                        } else {
                            None
                        };
                        let tenants: Vec<Result<T, tenantry::StoreError>> = rows
                            .into_iter()
                            .map(|(_, sqlx::types::Json(t))| Ok(t))
                            .collect();
                        Ok(Some((futures_util::stream::iter(tenants), next)))
                    },
                );
                futures_util::TryStreamExt::try_flatten(pages)
            }

            async fn insert(&self, tenant: &T) -> Result<(), tenantry::StoreError> {
                let id = tenant.id();
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(tenantry::StoreError::backend)?;
                match sqlx::query($sql.insert)
                    .bind(id.as_str())
                    .bind(sqlx::types::Json(tenant))
                    .execute(&mut *tx)
                    .await
                {
                    Ok(_) => {}
                    Err(err) if is_unique_violation(&err) => {
                        return Err(tenantry::StoreError::AlreadyExists(id.clone()));
                    }
                    Err(err) => return Err(tenantry::StoreError::backend(err)),
                }
                // Checked after the insert, in the same transaction: a delete of the same id that
                // committed while the insert waited on its row lock is visible here.
                if !self.reuse_ids {
                    let retired: bool = sqlx::query_scalar($sql.is_retired)
                        .bind(id.as_str())
                        .fetch_one(&mut *tx)
                        .await
                        .map_err(tenantry::StoreError::backend)?;
                    if retired {
                        return Err(tenantry::StoreError::Retired(id.clone()));
                    }
                }
                tx.commit().await.map_err(tenantry::StoreError::backend)
            }

            async fn delete(&self, id: &tenantry::TenantId) -> Result<bool, tenantry::StoreError> {
                let mut tx = self
                    .pool
                    .begin()
                    .await
                    .map_err(tenantry::StoreError::backend)?;
                // Explicitly, not only through the foreign key: SQLite enforces foreign keys only
                // when the connection enables them.
                sqlx::query($sql.delete_domains)
                    .bind(id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(tenantry::StoreError::backend)?;
                let deleted = sqlx::query($sql.delete)
                    .bind(id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(tenantry::StoreError::backend)?
                    .rows_affected()
                    > 0;
                if deleted && !self.reuse_ids {
                    sqlx::query($sql.retire)
                        .bind(id.as_str())
                        .execute(&mut *tx)
                        .await
                        .map_err(tenantry::StoreError::backend)?;
                }
                tx.commit().await.map_err(tenantry::StoreError::backend)?;
                Ok(deleted)
            }

            async fn update(&self, tenant: &T) -> Result<bool, tenantry::StoreError> {
                Ok(sqlx::query($sql.update)
                    .bind(sqlx::types::Json(tenant))
                    .bind(tenant.id().as_str())
                    .execute(&self.pool)
                    .await
                    .map_err(tenantry::StoreError::backend)?
                    .rows_affected()
                    > 0)
            }
        }
    };
}

#[cfg(feature = "postgres")]
tenant_store! {
    /// A [`TenantStore`](tenantry::TenantStore) backed by tables in the central PostgreSQL
    /// database (see [`SETUP_SQL`]).
    PgTenantStore, sqlx::PgPool, POSTGRES, "PostgreSQL"
}

#[cfg(feature = "mysql")]
tenant_store! {
    /// A [`TenantStore`](tenantry::TenantStore) backed by tables in a central MySQL database (see
    /// [`MYSQL_SETUP_SQL`]).
    MySqlTenantStore, sqlx::MySqlPool, MYSQL, "MySQL"
}

#[cfg(feature = "sqlite")]
tenant_store! {
    /// A [`TenantStore`](tenantry::TenantStore) backed by tables in a central SQLite database
    /// (see [`SQLITE_SETUP_SQL`]). Use a different file than the tenants' directory.
    SqliteTenantStore, sqlx::SqlitePool, SQLITE, "SQLite"
}
