//! `PgTenantStore` against PostgreSQL.

#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel};
use futures_util::TryStreamExt;
use tenantry::{StoreError, TenantStore};
use tenantry_sqlx::PgTenantStore;

#[tokio::test(flavor = "multi_thread")]
async fn stores_tenants_and_domains() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let admin = common::admin_pool(&options).await;
    let database = format!("{}store", common::unique_prefix());
    let central =
        common::admin_pool(&common::scratch_database(&admin, &options, &database).await).await;

    let store = PgTenantStore::<Hotel>::new(central.clone());
    store.setup().await.unwrap();
    store.setup().await.unwrap(); // idempotent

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

    let id = "h007".parse().unwrap();
    assert_eq!(store.find(&id).await.unwrap(), Some(hotel("h007")));
    store.add_domain("Grand.Example.com", &id).await.unwrap();
    assert!(
        store
            .add_domain("grand.example.com", &"h008".parse().unwrap())
            .await
            .is_err()
    );
    assert_eq!(
        store.find_by_domain("grand.example.com").await.unwrap(),
        Some(hotel("h007"))
    );
    assert_eq!(
        store.find_by_domain("other.example.com").await.unwrap(),
        None
    );

    // Deleting a tenant removes its domains.
    assert!(store.delete(&id).await.unwrap());
    assert!(!store.delete(&id).await.unwrap());
    assert_eq!(
        store.find_by_domain("grand.example.com").await.unwrap(),
        None
    );

    // A deleted tenant's id is retired: a new tenant can't take it, and inherit its rows.
    assert!(matches!(
        store.insert(&hotel("h007")).await,
        Err(StoreError::Retired(_))
    ));
    assert!(store.release_id(&id).await.unwrap());
    store.insert(&hotel("h007")).await.unwrap();

    // Unless the store is told ids may be reused.
    let reusing = PgTenantStore::<Hotel>::new(central.clone()).allow_id_reuse();
    let h009 = "h009".parse().unwrap();
    assert!(reusing.delete(&h009).await.unwrap());
    reusing.insert(&hotel("h009")).await.unwrap();

    // A malformed id in the table is rejected on read, not trusted.
    sqlx::query(
        "INSERT INTO tenants (id, data) VALUES ('bad', '{\"id\": \"Not Valid\", \"name\": \"x\"}')",
    )
    .execute(&central)
    .await
    .unwrap();
    assert!(store.find(&"bad".parse().unwrap()).await.is_err());

    central.close().await;
    common::drop_databases(&admin, &database).await;
}
