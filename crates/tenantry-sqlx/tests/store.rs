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

/// Two processes, each with its own cache: a change made through one, or with plain SQL, reaches
/// the other's cache through NOTIFY.
#[tokio::test(flavor = "multi_thread")]
async fn changes_reach_other_processes_caches() {
    use std::time::Duration;
    use tenantry::CachedStore;
    use tenantry_sqlx::invalidation;

    let Some(options) = common::admin_options() else {
        return;
    };
    let admin = common::admin_pool(&options).await;
    let database = format!("{}notify", common::unique_prefix());
    let central =
        common::admin_pool(&common::scratch_database(&admin, &options, &database).await).await;
    let base = PgTenantStore::<common::Hotel>::new(central.clone()).allow_id_reuse();
    base.setup().await.unwrap();
    invalidation::install(&central).await.unwrap();
    invalidation::install(&central).await.unwrap(); // idempotent

    let here = CachedStore::new(base.clone(), Duration::from_secs(3600));
    let there = CachedStore::new(base.clone(), Duration::from_secs(3600));
    let listener = invalidation::listen(&central, there.clone()).await.unwrap();

    /// Waits until `there` sees `expected` for `id`.
    async fn eventually(
        store: &CachedStore<PgTenantStore<common::Hotel>>,
        id: &str,
        expected: Option<&str>,
    ) {
        for _ in 0..100 {
            let found = store.find(&id.parse().unwrap()).await.unwrap();
            if found.as_ref().map(|h| h.name.as_str()) == expected {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("{id}: the other process's cache never saw {expected:?}");
    }

    here.insert(&common::hotel("acme")).await.unwrap();
    eventually(&there, "acme", Some("Hotel acme")).await;

    // Changed with plain SQL, in no process.
    sqlx::query(
        "UPDATE tenants SET data = jsonb_set(data, '{name}', '\"Acme Resort\"') WHERE id = 'acme'",
    )
    .execute(&central)
    .await
    .unwrap();
    eventually(&there, "acme", Some("Acme Resort")).await;

    // A domain moved to another tenant.
    here.insert(&common::hotel("globex")).await.unwrap();
    base.add_domain("shared.example.com", &"acme".parse().unwrap())
        .await
        .unwrap();
    assert_eq!(
        there
            .find_by_domain("shared.example.com")
            .await
            .unwrap()
            .unwrap()
            .id
            .as_str(),
        "acme"
    );
    base.remove_domain("shared.example.com").await.unwrap();
    base.add_domain("shared.example.com", &"globex".parse().unwrap())
        .await
        .unwrap();
    let mut moved = false;
    for _ in 0..100 {
        if there
            .find_by_domain("shared.example.com")
            .await
            .unwrap()
            .map(|h| h.id.as_str().to_owned())
            == Some("globex".into())
        {
            moved = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(moved, "the moved domain stayed cached on the old tenant");

    // Deleted through the other process.
    here.delete(&"acme".parse().unwrap()).await.unwrap();
    eventually(&there, "acme", None).await;

    listener.abort();
    central.close().await;
    common::drop_databases(&admin, &database).await;
}
