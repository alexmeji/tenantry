//! Shared helpers for the integration tests.
//!
//! The tests need `TENANTRY_TEST_DATABASE_URL` (a superuser URL, see `docker-compose.yml`). Without
//! it they are skipped, unless `TENANTRY_REQUIRE_DB=1` (for local full runs), where a missing database is a
//! failure rather than a silent pass.

#![allow(dead_code, unreachable_pub, clippy::unwrap_used, clippy::expect_used)]

use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
#[cfg(feature = "postgres")]
use sqlx::PgPool;
use sqlx::migrate::Migrator;
#[cfg(feature = "postgres")]
use sqlx::postgres::PgConnectOptions;
use tenantry::{Tenant, TenantId};
use tenantry_sqlx::TenantWithDatabase;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Hotel {
    pub id: TenantId,
    pub name: String,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

impl TenantWithDatabase for Hotel {}

pub fn hotel(id: &str) -> Hotel {
    Hotel {
        id: id.parse().unwrap(),
        name: format!("Hotel {id}"),
    }
}

#[cfg(feature = "postgres")]
/// The admin connection options, or `None` to skip the test.
pub fn admin_options() -> Option<PgConnectOptions> {
    match std::env::var("TENANTRY_TEST_DATABASE_URL") {
        Ok(url) => Some(
            url.parse()
                .expect("TENANTRY_TEST_DATABASE_URL is not a valid URL"),
        ),
        Err(_) => {
            assert!(
                std::env::var_os("TENANTRY_REQUIRE_DB").is_none(),
                "TENANTRY_REQUIRE_DB is set but TENANTRY_TEST_DATABASE_URL is not"
            );
            eprintln!("skipping: TENANTRY_TEST_DATABASE_URL is not set");
            None
        }
    }
}

/// A name prefix unique to this test run, so tests can run in parallel and leave nothing shared.
pub fn unique_prefix() -> String {
    static COUNTER: AtomicU32 = AtomicU32::new(0);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .subsec_nanos();
    let n = COUNTER.fetch_add(1, Ordering::Relaxed);
    format!("tt{:x}{n}_", (nanos ^ std::process::id()) & 0xff_ffff)
}

#[cfg(feature = "postgres")]
pub async fn admin_pool(options: &PgConnectOptions) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(2)
        .connect_with(options.clone())
        .await
        .unwrap()
}

pub async fn migrator() -> Migrator {
    Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/migrations"
    )))
    .await
    .unwrap()
}

pub async fn broken_migrator() -> Migrator {
    Migrator::new(Path::new(concat!(
        env!("CARGO_MANIFEST_DIR"),
        "/tests/migrations_broken"
    )))
    .await
    .unwrap()
}

#[cfg(feature = "postgres")]
/// Creates a scratch database and returns options pointing at it.
pub async fn scratch_database(
    admin: &PgPool,
    options: &PgConnectOptions,
    name: &str,
) -> PgConnectOptions {
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE \"{name}\"")))
        .execute(admin)
        .await
        .unwrap();
    options.clone().database(name)
}

#[cfg(feature = "postgres")]
/// Drops every database whose name starts with `prefix`.
pub async fn drop_databases(admin: &PgPool, prefix: &str) {
    let names: Vec<String> =
        sqlx::query_scalar("SELECT datname FROM pg_database WHERE starts_with(datname, $1)")
            .bind(prefix)
            .fetch_all(admin)
            .await
            .unwrap();
    for name in names {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "DROP DATABASE IF EXISTS \"{name}\" WITH (FORCE)"
        )))
        .execute(admin)
        .await
        .unwrap();
    }
}

#[cfg(feature = "postgres")]
pub async fn database_exists(admin: &PgPool, name: &str) -> bool {
    sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_database WHERE datname = $1)")
        .bind(name)
        .fetch_one(admin)
        .await
        .unwrap()
}

#[cfg(feature = "postgres")]
/// Server connections open to databases starting with `prefix`.
pub async fn open_connections(admin: &PgPool, prefix: &str) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM pg_stat_activity WHERE starts_with(datname, $1)")
        .bind(prefix)
        .fetch_one(admin)
        .await
        .unwrap()
}

/// The same checks for every engine's tenant store. `domains` adds and removes a domain through
/// the store's own (non-trait) methods.
#[cfg(feature = "store")]
pub async fn exercise_store<S>(store: &S, reusing: &S, domains: impl StoreDomains)
where
    S: tenantry::TenantStore<Tenant = Hotel>,
{
    use futures_util::TryStreamExt as _;
    use tenantry::StoreError;

    // More than one page (200 rows), to exercise keyset pagination.
    for i in 0..450 {
        store.insert(&hotel(&format!("h{i:03}"))).await.unwrap();
    }
    assert!(matches!(
        store.insert(&hotel("h000")).await,
        Err(StoreError::AlreadyExists(_))
    ));
    let all: Vec<Hotel> = store.all().try_collect().await.unwrap();
    assert_eq!(all.len(), 450);
    assert!(all.windows(2).all(|w| w[0].id.as_str() < w[1].id.as_str()));

    let id: TenantId = "h007".parse().unwrap();
    assert_eq!(store.find(&id).await.unwrap(), Some(hotel("h007")));
    domains.add("Grand.Example.com", &id).await.unwrap();
    assert!(matches!(
        domains
            .add("grand.example.com", &"h008".parse().unwrap())
            .await,
        Err(StoreError::AlreadyExists(_))
    ));
    assert_eq!(
        store.find_by_domain("GRAND.example.com").await.unwrap(),
        Some(hotel("h007"))
    );
    assert_eq!(
        store.find_by_domain("other.example.com").await.unwrap(),
        None
    );

    // Updating replaces the data and keeps the domains. Storing the same data again still
    // counts as found (MySQL reports changed rows, not matched ones, unless told otherwise).
    assert!(store.update(&hotel("h007")).await.unwrap());
    let renamed = Hotel {
        name: "Grand Hotel".into(),
        ..hotel("h007")
    };
    assert!(store.update(&renamed).await.unwrap());
    assert_eq!(store.find(&id).await.unwrap(), Some(renamed.clone()));
    assert_eq!(
        store.find_by_domain("grand.example.com").await.unwrap(),
        Some(renamed)
    );
    assert!(!store.update(&hotel("nobody")).await.unwrap());
    assert_eq!(store.find(&"nobody".parse().unwrap()).await.unwrap(), None);

    // Deleting a tenant removes its domains, and retires its id.
    assert!(store.delete(&id).await.unwrap());
    assert!(!store.delete(&id).await.unwrap());
    assert_eq!(
        store.find_by_domain("grand.example.com").await.unwrap(),
        None
    );
    assert!(matches!(
        store.insert(&hotel("h007")).await,
        Err(StoreError::Retired(_))
    ));
    assert!(domains.release(&id).await.unwrap());
    store.insert(&hotel("h007")).await.unwrap();

    // A store that may reuse ids.
    let h009: TenantId = "h009".parse().unwrap();
    assert!(reusing.delete(&h009).await.unwrap());
    reusing.insert(&hotel("h009")).await.unwrap();
}

/// The non-trait methods every tenant store has.
#[cfg(feature = "store")]
pub trait StoreDomains {
    fn add(
        &self,
        domain: &str,
        id: &TenantId,
    ) -> impl Future<Output = Result<(), tenantry::StoreError>>;
    fn release(&self, id: &TenantId) -> impl Future<Output = Result<bool, tenantry::StoreError>>;
}

/// Implements [`StoreDomains`] for a store type.
#[cfg(feature = "store")]
#[macro_export]
macro_rules! store_domains {
    ($store:ty) => {
        impl common::StoreDomains for &$store {
            async fn add(
                &self,
                domain: &str,
                id: &tenantry::TenantId,
            ) -> Result<(), tenantry::StoreError> {
                self.add_domain(domain, id).await
            }
            async fn release(&self, id: &tenantry::TenantId) -> Result<bool, tenantry::StoreError> {
                self.release_id(id).await
            }
        }
    };
}
