//! [`PgTenantStore`]: tenants stored in the central PostgreSQL database.

use std::fmt;
use std::marker::PhantomData;

use futures_core::Stream;
use serde::Serialize;
use serde::de::DeserializeOwned;
use sqlx::PgPool;
use sqlx::types::Json;
use tenantry::{StoreError, Tenant, TenantId, TenantStore};

/// The tables [`PgTenantStore`] uses. Idempotent; run it from a central migration or with
/// [`PgTenantStore::setup`].
pub const SETUP_SQL: &str = "\
CREATE TABLE IF NOT EXISTS tenants (
    id         text PRIMARY KEY,
    data       jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS tenant_domains (
    domain    text PRIMARY KEY,
    tenant_id text NOT NULL REFERENCES tenants (id) ON DELETE CASCADE
);
CREATE INDEX IF NOT EXISTS tenant_domains_tenant_id ON tenant_domains (tenant_id);
";

/// Rows read per query by [`TenantStore::all`].
const PAGE_SIZE: i64 = 200;

/// A [`TenantStore`] backed by two tables in the central database (see [`SETUP_SQL`]).
///
/// The whole tenant is stored as JSON, like Laravel tenancy's `data` column: add fields to your
/// tenant type without a migration. Domains live in their own table, so a domain lookup is an
/// index lookup, and a domain belongs to at most one tenant.
pub struct PgTenantStore<T> {
    pool: PgPool,
    _tenant: PhantomData<fn() -> T>,
}

impl<T> Clone for PgTenantStore<T> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            _tenant: PhantomData,
        }
    }
}

impl<T> fmt::Debug for PgTenantStore<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PgTenantStore").finish_non_exhaustive()
    }
}

impl<T> PgTenantStore<T>
where
    T: Tenant + Serialize + DeserializeOwned + Unpin,
{
    /// A store on `pool`, a pool to the central database.
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            _tenant: PhantomData,
        }
    }

    /// Creates the tables if they don't exist.
    ///
    /// # Errors
    ///
    /// Database errors.
    pub async fn setup(&self) -> Result<(), sqlx::Error> {
        sqlx::raw_sql(SETUP_SQL).execute(&self.pool).await?;
        Ok(())
    }

    /// Points `domain` at the tenant `id`. Domains are stored lowercase.
    ///
    /// # Errors
    ///
    /// [`StoreError::AlreadyExists`] if the domain already belongs to a tenant, and backend errors
    /// (including a tenant that doesn't exist).
    pub async fn add_domain(&self, domain: &str, id: &TenantId) -> Result<(), StoreError> {
        let result = sqlx::query(
            "INSERT INTO tenant_domains (domain, tenant_id) VALUES ($1, $2) ON CONFLICT DO NOTHING",
        )
        .bind(domain.to_ascii_lowercase())
        .bind(id.as_str())
        .execute(&self.pool)
        .await
        .map_err(StoreError::backend)?;
        if result.rows_affected() == 0 {
            return Err(StoreError::AlreadyExists(id.clone()));
        }
        Ok(())
    }

    /// Removes `domain`. Returns whether it existed.
    ///
    /// # Errors
    ///
    /// Backend errors.
    pub async fn remove_domain(&self, domain: &str) -> Result<bool, StoreError> {
        let result = sqlx::query("DELETE FROM tenant_domains WHERE domain = $1")
            .bind(domain.to_ascii_lowercase())
            .execute(&self.pool)
            .await
            .map_err(StoreError::backend)?;
        Ok(result.rows_affected() > 0)
    }
}

impl<T> TenantStore for PgTenantStore<T>
where
    T: Tenant + Serialize + DeserializeOwned + Unpin,
{
    type Tenant = T;

    async fn find(&self, id: &TenantId) -> Result<Option<T>, StoreError> {
        let row: Option<Json<T>> = sqlx::query_scalar("SELECT data FROM tenants WHERE id = $1")
            .bind(id.as_str())
            .fetch_optional(&self.pool)
            .await
            .map_err(StoreError::backend)?;
        Ok(row.map(|Json(t)| t))
    }

    async fn find_by_domain(&self, domain: &str) -> Result<Option<T>, StoreError> {
        let row: Option<Json<T>> = sqlx::query_scalar(
            "SELECT t.data FROM tenant_domains d JOIN tenants t ON t.id = d.tenant_id WHERE d.domain = $1",
        )
        .bind(domain)
        .fetch_optional(&self.pool)
        .await
        .map_err(StoreError::backend)?;
        Ok(row.map(|Json(t)| t))
    }

    fn all(&self) -> impl Stream<Item = Result<T, StoreError>> + Send + '_ {
        // Keyset pagination (`WHERE id > last`), so a fleet of any size is read in constant memory
        // and tenants created during the walk don't shift pages.
        let pages =
            futures_util::stream::try_unfold(Some(String::new()), move |after| async move {
                let Some(after) = after else { return Ok(None) };
                let rows: Vec<(String, Json<T>)> = sqlx::query_as(
                    "SELECT id, data FROM tenants WHERE id > $1 ORDER BY id LIMIT $2",
                )
                .bind(&after)
                .bind(PAGE_SIZE)
                .fetch_all(&self.pool)
                .await
                .map_err(StoreError::backend)?;
                let next = if rows.len() < usize::try_from(PAGE_SIZE).unwrap_or(usize::MAX) {
                    None
                } else {
                    rows.last().map(|(id, _)| id.clone())
                };
                let tenants: Vec<Result<T, StoreError>> =
                    rows.into_iter().map(|(_, Json(t))| Ok(t)).collect();
                Ok(Some((futures_util::stream::iter(tenants), next)))
            });
        futures_util::TryStreamExt::try_flatten(pages)
    }

    async fn insert(&self, tenant: &T) -> Result<(), StoreError> {
        let result =
            sqlx::query("INSERT INTO tenants (id, data) VALUES ($1, $2) ON CONFLICT DO NOTHING")
                .bind(tenant.id().as_str())
                .bind(Json(tenant))
                .execute(&self.pool)
                .await
                .map_err(StoreError::backend)?;
        if result.rows_affected() == 0 {
            return Err(StoreError::AlreadyExists(tenant.id().clone()));
        }
        Ok(())
    }

    async fn delete(&self, id: &TenantId) -> Result<bool, StoreError> {
        let result = sqlx::query("DELETE FROM tenants WHERE id = $1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await
            .map_err(StoreError::backend)?;
        Ok(result.rows_affected() > 0)
    }
}
