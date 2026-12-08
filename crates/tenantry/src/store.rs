//! Where tenants live.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, PoisonError, RwLock};

use futures_core::Stream;

use crate::error::StoreError;
use crate::{Tenant, TenantId};

/// Where tenants live: usually a table in the central database.
///
/// Implement it over whatever already holds your tenants (a table, an API). The library ships
/// [`InMemoryStore`] for tests; database-backed stores live in integration crates.
pub trait TenantStore: Send + Sync + 'static {
    /// Your tenant type.
    type Tenant: Tenant;

    /// Finds a tenant by id.
    fn find(
        &self,
        id: &TenantId,
    ) -> impl Future<Output = Result<Option<Self::Tenant>, StoreError>> + Send;

    /// Finds the tenant that owns a domain (a full hostname, lowercase, without port).
    fn find_by_domain(
        &self,
        domain: &str,
    ) -> impl Future<Output = Result<Option<Self::Tenant>, StoreError>> + Send;

    /// Streams every tenant, for fleet operations. Implementations should page through the
    /// backend rather than load everything into memory.
    fn all(&self) -> impl Stream<Item = Result<Self::Tenant, StoreError>> + Send + '_;

    /// Inserts a new tenant.
    ///
    /// # Errors
    ///
    /// [`StoreError::AlreadyExists`] if a tenant with the same id exists.
    fn insert(&self, tenant: &Self::Tenant) -> impl Future<Output = Result<(), StoreError>> + Send;

    /// Deletes a tenant. Returns `false` if it didn't exist.
    ///
    /// A store for row-level isolation should not let the id be reused (see
    /// [`StoreError::Retired`]): nothing deletes a tenant's rows from shared tables, so a new tenant
    /// with the same id would see them.
    fn delete(&self, id: &TenantId) -> impl Future<Output = Result<bool, StoreError>> + Send;

    /// Replaces a stored tenant with `tenant`, matched by id. Returns `false` if it doesn't exist.
    ///
    /// The id can't change: it names the tenant's database, schema or rows. Domains are kept.
    ///
    /// # Errors
    ///
    /// The default implementation returns [`StoreError::Unsupported`], so stores written before
    /// this method existed keep compiling.
    fn update(
        &self,
        tenant: &Self::Tenant,
    ) -> impl Future<Output = Result<bool, StoreError>> + Send {
        let _ = tenant;
        async { Err(StoreError::Unsupported("update")) }
    }
}

/// An in-memory [`TenantStore`], for tests and examples.
///
/// Cloning shares the same underlying data.
#[derive(Debug)]
pub struct InMemoryStore<T> {
    inner: Arc<RwLock<Data<T>>>,
}

#[derive(Debug)]
struct Data<T> {
    tenants: BTreeMap<TenantId, T>,
    domains: HashMap<String, TenantId>,
}

impl<T> Default for InMemoryStore<T> {
    fn default() -> Self {
        Self {
            inner: Arc::new(RwLock::new(Data {
                tenants: BTreeMap::new(),
                domains: HashMap::new(),
            })),
        }
    }
}

impl<T> Clone for InMemoryStore<T> {
    fn clone(&self) -> Self {
        Self {
            inner: Arc::clone(&self.inner),
        }
    }
}

impl<T: Tenant + Clone> InMemoryStore<T> {
    /// Creates an empty store.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Creates a store holding `tenants`.
    #[must_use]
    pub fn with_tenants(tenants: impl IntoIterator<Item = T>) -> Self {
        let store = Self::new();
        {
            let mut data = store.write();
            for t in tenants {
                data.tenants.insert(t.id().clone(), t);
            }
        }
        store
    }

    /// Maps a domain to a tenant. Domains are stored lowercase.
    pub fn add_domain(&self, domain: &str, id: TenantId) {
        self.write().domains.insert(domain.to_ascii_lowercase(), id);
    }

    // A panic while holding the lock can't leave this data half-updated (every write is a single
    // map operation), so a poisoned lock is safe to keep using.
    fn read(&self) -> std::sync::RwLockReadGuard<'_, Data<T>> {
        self.inner.read().unwrap_or_else(PoisonError::into_inner)
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, Data<T>> {
        self.inner.write().unwrap_or_else(PoisonError::into_inner)
    }
}

impl<T: Tenant + Clone> TenantStore for InMemoryStore<T> {
    type Tenant = T;

    async fn find(&self, id: &TenantId) -> Result<Option<T>, StoreError> {
        Ok(self.read().tenants.get(id).cloned())
    }

    async fn find_by_domain(&self, domain: &str) -> Result<Option<T>, StoreError> {
        let data = self.read();
        Ok(data
            .domains
            .get(&domain.to_ascii_lowercase())
            .and_then(|id| data.tenants.get(id))
            .cloned())
    }

    fn all(&self) -> impl Stream<Item = Result<T, StoreError>> + Send + '_ {
        let snapshot: Vec<T> = self.read().tenants.values().cloned().collect();
        futures_util::stream::iter(snapshot.into_iter().map(Ok))
    }

    async fn insert(&self, tenant: &T) -> Result<(), StoreError> {
        let mut data = self.write();
        if data.tenants.contains_key(tenant.id()) {
            return Err(StoreError::AlreadyExists(tenant.id().clone()));
        }
        data.tenants.insert(tenant.id().clone(), tenant.clone());
        Ok(())
    }

    async fn delete(&self, id: &TenantId) -> Result<bool, StoreError> {
        let mut data = self.write();
        data.domains.retain(|_, owner| owner != id);
        Ok(data.tenants.remove(id).is_some())
    }

    async fn update(&self, tenant: &T) -> Result<bool, StoreError> {
        Ok(match self.write().tenants.get_mut(tenant.id()) {
            Some(stored) => {
                *stored = tenant.clone();
                true
            }
            None => false,
        })
    }
}
