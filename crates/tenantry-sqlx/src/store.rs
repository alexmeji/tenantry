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
pub const SETUP_SQL: &str = tenantry_postgres::sql::STORE_SETUP;

/// Rows read per query by [`TenantStore::all`].
const PAGE_SIZE: i64 = 200;

/// A [`TenantStore`] backed by tables in the central database (see [`SETUP_SQL`]).
///
/// The whole tenant is stored as JSON in a `data` column: add fields to your
/// tenant type without a migration. Domains live in their own table, so a domain lookup is an
/// index lookup, and a domain belongs to at most one tenant.
///
/// # Deleted ids are not reused
///
/// Deleting a tenant records its id in `tenant_retired_ids`, and inserting a tenant with that id
/// fails with [`StoreError::Retired`]. With row-level isolation, nothing deletes a tenant's rows
/// from the shared tables, so a new tenant with an old id would see them. Once you've removed
/// the old tenant's data, [`release_id`](Self::release_id) makes an id available again. With
/// database or schema isolation, where deprovisioning drops the data,
/// [`allow_id_reuse`](Self::allow_id_reuse) turns this off.
pub struct PgTenantStore<T> {
    pool: PgPool,
    reuse_ids: bool,
    _tenant: PhantomData<fn() -> T>,
}

impl<T> Clone for PgTenantStore<T> {
    fn clone(&self) -> Self {
        Self {
            pool: self.pool.clone(),
            reuse_ids: self.reuse_ids,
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
            reuse_ids: false,
            _tenant: PhantomData,
        }
    }

    /// Lets a new tenant take the id of a deleted one. Only safe when deleting a tenant also
    /// deletes its data: database or schema isolation with `deprovision_on_delete`.
    #[must_use]
    pub fn allow_id_reuse(mut self) -> Self {
        self.reuse_ids = true;
        self
    }

    /// Makes a deleted tenant's id available again. Call it once the old tenant's rows are gone.
    /// Returns whether the id was retired.
    ///
    /// # Errors
    ///
    /// Backend errors.
    pub async fn release_id(&self, id: &TenantId) -> Result<bool, StoreError> {
        let result = sqlx::query("DELETE FROM tenant_retired_ids WHERE id = $1")
            .bind(id.as_str())
            .execute(&self.pool)
            .await
            .map_err(StoreError::backend)?;
        Ok(result.rows_affected() > 0)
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
        // One statement: whether the id is retired, and the insert if it isn't.
        let (retired, inserted): (bool, bool) = sqlx::query_as(
            "WITH retired AS (
                 SELECT NOT $3 AND EXISTS (SELECT 1 FROM tenant_retired_ids WHERE id = $1) AS r
             ), ins AS (
                 INSERT INTO tenants (id, data)
                 SELECT $1, $2 FROM retired WHERE NOT r
                 ON CONFLICT DO NOTHING
                 RETURNING 1
             )
             SELECT (SELECT r FROM retired), EXISTS (SELECT 1 FROM ins)",
        )
        .bind(tenant.id().as_str())
        .bind(Json(tenant))
        .bind(self.reuse_ids)
        .fetch_one(&self.pool)
        .await
        .map_err(StoreError::backend)?;
        if retired {
            return Err(StoreError::Retired(tenant.id().clone()));
        }
        if !inserted {
            return Err(StoreError::AlreadyExists(tenant.id().clone()));
        }
        Ok(())
    }

    async fn delete(&self, id: &TenantId) -> Result<bool, StoreError> {
        let deleted: i64 = sqlx::query_scalar(
            "WITH gone AS (
                 DELETE FROM tenants WHERE id = $1 RETURNING id
             ), retire AS (
                 INSERT INTO tenant_retired_ids (id)
                 SELECT id FROM gone WHERE NOT $2
                 ON CONFLICT DO NOTHING
             )
             SELECT count(*) FROM gone",
        )
        .bind(id.as_str())
        .bind(self.reuse_ids)
        .fetch_one(&self.pool)
        .await
        .map_err(StoreError::backend)?;
        Ok(deleted > 0)
    }
}
