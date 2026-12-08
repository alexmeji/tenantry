//! [`CachedStore`]: a [`TenantStore`] that remembers recent lookups.

use std::collections::HashMap;
use std::fmt;
use std::hash::Hash;
use std::sync::{Arc, Mutex, PoisonError};
use std::time::{Duration, Instant};

use futures_core::Stream;

use crate::error::{BoxError, StoreError};
use crate::event::{Listener, TenancyEvent};
use crate::store::TenantStore;
use crate::{Tenant, TenantId};

/// Default for [`CachedStore::max_entries`].
const DEFAULT_MAX_ENTRIES: usize = 10_000;

/// A [`TenantStore`] that keeps the tenants it found for a while, so resolving a request doesn't
/// query the store every time.
///
/// ```
/// use std::time::Duration;
/// use tenantry::{CachedStore, InMemoryStore, Tenancy, Tenant, TenantId};
///
/// # #[derive(Clone)] struct Hotel { id: TenantId }
/// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
/// let store = CachedStore::new(InMemoryStore::<Hotel>::new(), Duration::from_secs(30));
/// let tenancy = Tenancy::builder(store.clone())
///     // Forget a tenant as soon as it's deleted, even if another store handle deletes it.
///     .listener(store.clone())
///     .build();
/// ```
///
/// # What is cached, and for how long
///
/// - `find` and `find_by_domain` hits, for at most the TTL. Misses aren't cached, so a new tenant
///   resolves at once.
/// - Deleting through this store forgets the tenant at once. Registered as a [`Listener`], it also
///   forgets tenants deleted through [`Tenancy::delete`](crate::Tenancy::delete) on another handle.
/// - **Other processes:** a tenant deleted or changed by another process can still be served from
///   this process's cache until its entry expires. Keep the TTL short, or call
///   [`invalidate`](Self::invalidate) when you learn of a change (from a message queue, for
///   example). With database or schema isolation, a tenant whose storage is gone fails at its
///   first query anyway.
/// - **Domains** are added and removed on the inner store, which this cache doesn't see: call
///   [`invalidate_domain`](Self::invalidate_domain) after changing one, or a removed or moved
///   domain keeps resolving to its previous owner until the TTL. (`tenantry-sqlx`'s
///   invalidation listener does it for you on PostgreSQL.)
/// - Updating through this store forgets the tenant at once, and as a listener it forgets
///   tenants updated through [`Tenancy::update`](crate::Tenancy::update) on another handle.
///
/// At most [`max_entries`](Self::max_entries) tenants are kept per lookup kind; past that, expired
/// entries go first, then arbitrary ones.
pub struct CachedStore<S: TenantStore> {
    inner: S,
    cache: Arc<Cache<S::Tenant>>,
}

struct Cache<T> {
    ttl: Duration,
    max_entries: usize,
    state: Mutex<State<T>>,
}

struct State<T> {
    by_id: HashMap<TenantId, Entry<T>>,
    by_domain: HashMap<String, Entry<T>>,
    /// Bumped by every invalidation. A lookup that started before one doesn't store its result,
    /// so a query in flight can't put back a tenant that was just deleted.
    generation: u64,
}

struct Entry<T> {
    tenant: T,
    expires: Instant,
}

impl<S: TenantStore> CachedStore<S>
where
    S::Tenant: Clone,
{
    /// Caches lookups in `inner` for `ttl`.
    pub fn new(inner: S, ttl: Duration) -> Self {
        Self {
            inner,
            cache: Arc::new(Cache {
                ttl,
                max_entries: DEFAULT_MAX_ENTRIES,
                state: Mutex::new(State {
                    by_id: HashMap::new(),
                    by_domain: HashMap::new(),
                    generation: 0,
                }),
            }),
        }
    }

    /// The most tenants kept per lookup kind (by id, by domain). Default 10 000.
    ///
    /// # Panics
    ///
    /// If called after the store was cloned: set it right after [`new`](Self::new).
    #[must_use]
    pub fn max_entries(mut self, max: usize) -> Self {
        Arc::get_mut(&mut self.cache)
            .expect("set max_entries before cloning the store")
            .max_entries = max;
        self
    }

    /// The wrapped store.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// Forgets the tenant `id`, under every domain.
    pub fn invalidate(&self, id: &TenantId) {
        let mut state = self.cache.lock();
        state.generation += 1;
        state.by_id.remove(id);
        state.by_domain.retain(|_, entry| entry.tenant.id() != id);
    }

    /// Forgets which tenant `domain` belongs to. Call it after adding, moving or removing a
    /// domain on the inner store.
    pub fn invalidate_domain(&self, domain: &str) {
        let domain = domain.trim_end_matches('.').to_ascii_lowercase();
        let mut state = self.cache.lock();
        state.generation += 1;
        state.by_domain.remove(&domain);
    }

    /// Forgets every tenant.
    pub fn clear(&self) {
        let mut state = self.cache.lock();
        state.generation += 1;
        state.by_id.clear();
        state.by_domain.clear();
    }
}

impl<T: Clone> Cache<T> {
    // Every critical section is a few map operations that can't panic halfway, so a poisoned
    // lock holds consistent data.
    fn lock(&self) -> std::sync::MutexGuard<'_, State<T>> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    fn get<K, Q>(
        &self,
        map: impl Fn(&mut State<T>) -> &mut HashMap<K, Entry<T>>,
        key: &Q,
    ) -> (Option<T>, u64)
    where
        K: Eq + Hash + std::borrow::Borrow<Q>,
        Q: Eq + Hash + ?Sized,
    {
        let mut state = self.lock();
        let generation = state.generation;
        let entries = map(&mut state);
        let hit = match entries.get(key) {
            Some(entry) if entry.expires > Instant::now() => Some(entry.tenant.clone()),
            Some(_) => {
                entries.remove(key);
                None
            }
            None => None,
        };
        (hit, generation)
    }

    fn put<K: Eq + Hash + Clone>(
        &self,
        map: impl Fn(&mut State<T>) -> &mut HashMap<K, Entry<T>>,
        key: K,
        tenant: T,
        generation: u64,
    ) {
        if self.max_entries == 0 {
            return;
        }
        let mut state = self.lock();
        if state.generation != generation {
            return;
        }
        let entries = map(&mut state);
        if entries.len() >= self.max_entries {
            let now = Instant::now();
            entries.retain(|_, entry| entry.expires > now);
        }
        if entries.len() >= self.max_entries
            && let Some(victim) = entries.keys().next().cloned()
        {
            entries.remove(&victim);
        }
        entries.insert(
            key,
            Entry {
                tenant,
                expires: Instant::now() + self.ttl,
            },
        );
    }
}

impl<S: TenantStore + Clone> Clone for CachedStore<S> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            cache: Arc::clone(&self.cache),
        }
    }
}

impl<S: TenantStore + fmt::Debug> fmt::Debug for CachedStore<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CachedStore")
            .field("inner", &self.inner)
            .field("ttl", &self.cache.ttl)
            .field("max_entries", &self.cache.max_entries)
            .finish_non_exhaustive()
    }
}

impl<S: TenantStore> TenantStore for CachedStore<S>
where
    S::Tenant: Clone,
{
    type Tenant = S::Tenant;

    async fn find(&self, id: &TenantId) -> Result<Option<S::Tenant>, StoreError> {
        let (hit, generation) = self.cache.get(|s| &mut s.by_id, id);
        if hit.is_some() {
            return Ok(hit);
        }
        let found = self.inner.find(id).await?;
        if let Some(tenant) = &found {
            self.cache
                .put(|s| &mut s.by_id, id.clone(), tenant.clone(), generation);
        }
        Ok(found)
    }

    async fn find_by_domain(&self, domain: &str) -> Result<Option<S::Tenant>, StoreError> {
        let domain = domain.to_ascii_lowercase();
        let (hit, generation) = self.cache.get(|s| &mut s.by_domain, domain.as_str());
        if hit.is_some() {
            return Ok(hit);
        }
        let found = self.inner.find_by_domain(&domain).await?;
        if let Some(tenant) = &found {
            self.cache
                .put(|s| &mut s.by_domain, domain, tenant.clone(), generation);
        }
        Ok(found)
    }

    fn all(&self) -> impl Stream<Item = Result<S::Tenant, StoreError>> + Send + '_ {
        self.inner.all()
    }

    async fn insert(&self, tenant: &S::Tenant) -> Result<(), StoreError> {
        self.inner.insert(tenant).await
    }

    async fn delete(&self, id: &TenantId) -> Result<bool, StoreError> {
        // Forget it before and after: a lookup that runs during the delete can't keep it.
        self.invalidate(id);
        let deleted = self.inner.delete(id).await;
        self.invalidate(id);
        deleted
    }

    async fn update(&self, tenant: &S::Tenant) -> Result<bool, StoreError> {
        // As for delete: a lookup running during the update can't keep the old tenant.
        self.invalidate(tenant.id());
        let updated = self.inner.update(tenant).await;
        self.invalidate(tenant.id());
        updated
    }
}

impl<S: TenantStore> Listener for CachedStore<S>
where
    S::Tenant: Clone,
{
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        if let TenancyEvent::Deleted { .. } | TenancyEvent::Updated { .. } = event {
            self.invalidate(event.tenant_id());
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::sync::atomic::{AtomicUsize, Ordering};

    use super::*;
    use crate::InMemoryStore;

    #[derive(Clone, Debug, PartialEq)]
    struct Hotel {
        id: TenantId,
        name: &'static str,
    }

    impl Tenant for Hotel {
        fn id(&self) -> &TenantId {
            &self.id
        }
    }

    fn hotel(id: &str, name: &'static str) -> Hotel {
        Hotel {
            id: TenantId::new(id).unwrap(),
            name,
        }
    }

    /// Counts the lookups that reach the store.
    #[derive(Clone)]
    struct Counting {
        inner: InMemoryStore<Hotel>,
        lookups: Arc<AtomicUsize>,
    }

    impl TenantStore for Counting {
        type Tenant = Hotel;
        async fn find(&self, id: &TenantId) -> Result<Option<Hotel>, StoreError> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            self.inner.find(id).await
        }
        async fn find_by_domain(&self, domain: &str) -> Result<Option<Hotel>, StoreError> {
            self.lookups.fetch_add(1, Ordering::SeqCst);
            self.inner.find_by_domain(domain).await
        }
        fn all(&self) -> impl Stream<Item = Result<Hotel, StoreError>> + Send + '_ {
            self.inner.all()
        }
        async fn insert(&self, tenant: &Hotel) -> Result<(), StoreError> {
            self.inner.insert(tenant).await
        }
        async fn delete(&self, id: &TenantId) -> Result<bool, StoreError> {
            self.inner.delete(id).await
        }
    }

    fn counting(ttl: Duration) -> (CachedStore<Counting>, Arc<AtomicUsize>) {
        let inner = InMemoryStore::with_tenants([hotel("acme", "Acme")]);
        inner.add_domain("acme.example.com", TenantId::new("acme").unwrap());
        let lookups = Arc::new(AtomicUsize::new(0));
        let store = Counting {
            inner,
            lookups: Arc::clone(&lookups),
        };
        (CachedStore::new(store, ttl), lookups)
    }

    #[tokio::test]
    async fn hits_are_served_from_the_cache_until_they_expire() {
        let (store, lookups) = counting(Duration::from_millis(100));
        let id = TenantId::new("acme").unwrap();
        for _ in 0..3 {
            assert!(store.find(&id).await.unwrap().is_some());
            assert!(
                store
                    .find_by_domain("ACME.example.com")
                    .await
                    .unwrap()
                    .is_some()
            );
        }
        assert_eq!(lookups.load(Ordering::SeqCst), 2);

        tokio::time::sleep(Duration::from_millis(150)).await;
        store.find(&id).await.unwrap();
        assert_eq!(
            lookups.load(Ordering::SeqCst),
            3,
            "an expired entry was served"
        );
    }

    #[tokio::test]
    async fn misses_are_not_cached() {
        let (store, lookups) = counting(Duration::from_secs(60));
        let id = TenantId::new("globex").unwrap();
        assert!(store.find(&id).await.unwrap().is_none());
        store.insert(&hotel("globex", "Globex")).await.unwrap();
        assert!(store.find(&id).await.unwrap().is_some());
        assert_eq!(lookups.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn a_deleted_tenant_is_forgotten_by_id_and_by_domain() {
        let (store, _) = counting(Duration::from_secs(60));
        let id = TenantId::new("acme").unwrap();
        store.find(&id).await.unwrap();
        store.find_by_domain("acme.example.com").await.unwrap();

        // Deleted through another handle of the inner store: the event reaches the cache.
        assert!(store.inner().delete(&id).await.unwrap());
        assert!(
            store.find(&id).await.unwrap().is_some(),
            "still cached, as expected"
        );
        Listener::handle(&store, &TenancyEvent::Deleted { id: &id })
            .await
            .unwrap();
        assert!(store.find(&id).await.unwrap().is_none());
        assert!(
            store
                .find_by_domain("acme.example.com")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn a_lookup_in_flight_does_not_bring_back_a_deleted_tenant() {
        let (store, _) = counting(Duration::from_secs(60));
        let id = TenantId::new("acme").unwrap();
        // A lookup reads the generation, the tenant is invalidated, then the lookup stores what
        // it read before the invalidation.
        let (_, generation) = store.cache.get(|s| &mut s.by_id, &id);
        let stale = store.inner().find(&id).await.unwrap().unwrap();
        store.invalidate(&id);
        store
            .cache
            .put(|s| &mut s.by_id, id.clone(), stale, generation);
        assert!(store.cache.get(|s| &mut s.by_id, &id).0.is_none());
    }

    #[tokio::test]
    async fn the_cache_stays_within_max_entries() {
        let inner = InMemoryStore::with_tenants((0..50).map(|n| Hotel {
            id: TenantId::new(format!("t{n}")).unwrap(),
            name: "x",
        }));
        let store = CachedStore::new(inner, Duration::from_secs(60)).max_entries(10);
        for n in 0..50 {
            store
                .find(&TenantId::new(format!("t{n}")).unwrap())
                .await
                .unwrap();
        }
        assert_eq!(store.cache.lock().by_id.len(), 10);
    }
}
