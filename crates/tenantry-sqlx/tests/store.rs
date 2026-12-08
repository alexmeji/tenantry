//! `PgTenantStore` against PostgreSQL.

#![allow(clippy::unwrap_used)]

mod common;

use tenantry::TenantStore;
use tenantry_sqlx::PgTenantStore;

store_domains!(PgTenantStore<common::Hotel>);

#[tokio::test(flavor = "multi_thread")]
async fn stores_tenants_and_domains() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let admin = common::admin_pool(&options).await;
    let database = format!("{}store", common::unique_prefix());
    let central =
        common::admin_pool(&common::scratch_database(&admin, &options, &database).await).await;

    let store = PgTenantStore::<common::Hotel>::new(central.clone());
    store.setup().await.unwrap();
    store.setup().await.unwrap(); // idempotent
    let reusing = PgTenantStore::new(central.clone()).allow_id_reuse();
    common::exercise_store(&store, &reusing, &store).await;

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

/// A delete and an insert of the same id, racing: the insert must never win with a retired id.
#[tokio::test(flavor = "multi_thread")]
async fn a_racing_delete_cannot_hand_its_id_to_an_insert() {
    let Some(options) = common::admin_options() else {
        return;
    };
    let admin = common::admin_pool(&options).await;
    let database = format!("{}race", common::unique_prefix());
    let central =
        common::admin_pool(&common::scratch_database(&admin, &options, &database).await).await;
    let store = PgTenantStore::<common::Hotel>::new(central.clone());
    store.setup().await.unwrap();

    for round in 0..40 {
        let id = format!("r{round}");
        store.insert(&common::hotel(&id)).await.unwrap();
        let tenant_id: tenantry::TenantId = id.parse().unwrap();
        let deleter = store.clone();
        let delete = tokio::spawn(async move { deleter.delete(&tenant_id).await });
        let inserter = store.clone();
        let tenant = common::hotel(&id);
        let insert = tokio::spawn(async move { inserter.insert(&tenant).await });
        let (deleted, inserted) = (delete.await.unwrap(), insert.await.unwrap());
        assert!(deleted.unwrap());
        // Either the insert ran first (AlreadyExists) or after the delete (Retired): never Ok.
        assert!(inserted.is_err(), "round {round}: a retired id was reused");
    }

    central.close().await;
    common::drop_databases(&admin, &database).await;
}
