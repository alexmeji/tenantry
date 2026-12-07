//! The tenant context follows futures, never threads, and only crosses into new tasks when asked.

mod common;

use std::time::Duration;

use common::{Hotel, id, store};
use tenantry::{FutureExt as _, Tenancy, TenancyError, current, current_tenant, try_current};

#[tokio::test]
async fn no_scope_means_no_tenant() {
    assert!(matches!(current(), Err(TenancyError::NoTenant)));
    assert!(try_current().is_none());
}

#[tokio::test]
async fn run_installs_the_tenant_and_removes_it_after() {
    let tenancy = Tenancy::builder(store(&["acme"])).build();

    let seen = tenancy
        .run_by_id(&id("acme"), async { current().unwrap().id().clone() })
        .await
        .unwrap();

    assert_eq!(seen, id("acme"));
    assert!(matches!(current(), Err(TenancyError::NoTenant)));
}

#[tokio::test]
async fn typed_access_and_type_mismatch() {
    #[derive(Clone)]
    struct Other(tenantry::TenantId);
    impl tenantry::Tenant for Other {
        fn id(&self) -> &tenantry::TenantId {
            &self.0
        }
    }

    let tenancy = Tenancy::builder(store(&["acme"])).build();
    tenancy
        .run_by_id(&id("acme"), async {
            assert_eq!(current_tenant::<Hotel>().unwrap().name, "Hotel acme");
            assert!(matches!(
                current_tenant::<Other>(),
                Err(TenancyError::TenantTypeMismatch { .. })
            ));
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn central_scope_is_distinct_from_no_scope() {
    let tenancy = Tenancy::builder(store(&[])).build();
    let err = tenancy.central(async { current().unwrap_err() }).await;
    assert!(matches!(err, TenancyError::CentralScope));
}

#[tokio::test]
async fn nested_scopes_restore_the_outer_tenant() {
    let tenancy = Tenancy::builder(store(&["a", "b"])).build();
    let t = tenancy.clone();

    tenancy
        .run_by_id(&id("a"), async move {
            assert_eq!(current().unwrap().id(), &id("a"));
            t.run_by_id(&id("b"), async {
                assert_eq!(current().unwrap().id(), &id("b"))
            })
            .await
            .unwrap();
            assert_eq!(current().unwrap().id(), &id("a"));
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn tokio_spawn_does_not_inherit_the_tenant() {
    let tenancy = Tenancy::builder(store(&["acme"])).build();

    let inner = tenancy
        .run_by_id(&id("acme"), async {
            tokio::spawn(async { current().map(|c| c.id().clone()) })
                .await
                .unwrap()
        })
        .await
        .unwrap();

    // Fail-closed: the child task has no tenant rather than some other tenant.
    assert!(matches!(inner, Err(TenancyError::NoTenant)));
}

#[tokio::test]
async fn tenantry_spawn_carries_the_tenant() {
    let tenancy = Tenancy::builder(store(&["acme"])).build();

    let (task, blocking) = tenancy
        .run_by_id(&id("acme"), async {
            let task = tenantry::spawn(async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                current().unwrap().id().clone()
            });
            let blocking = tenantry::spawn_blocking(|| current().unwrap().id().clone());
            (task.await.unwrap(), blocking.await.unwrap())
        })
        .await
        .unwrap();

    assert_eq!(task, id("acme"));
    assert_eq!(blocking, id("acme"));
}

#[tokio::test]
// Returning the JoinHandle out of the scope is the point of this test.
#[allow(clippy::async_yields_async)]
async fn spawned_task_outlives_the_scope_with_its_context() {
    let tenancy = Tenancy::builder(store(&["acme"])).build();

    let handle = tenancy
        .run_by_id(&id("acme"), async {
            tenantry::spawn(async {
                tokio::time::sleep(Duration::from_millis(20)).await;
                current().unwrap().id().clone()
            })
        })
        .await
        .unwrap();

    // The scope that spawned it has already ended.
    assert_eq!(handle.await.unwrap(), id("acme"));
}

#[tokio::test]
async fn spawn_outside_a_scope_has_no_tenant() {
    let result = tenantry::spawn(async { current().map(|_| ()) })
        .await
        .unwrap();
    assert!(matches!(result, Err(TenancyError::NoTenant)));
}

#[tokio::test]
async fn central_scope_propagates_through_spawn() {
    let tenancy = Tenancy::builder(store(&[])).build();
    let err = tenancy
        .central(async {
            tenantry::spawn(async { current().unwrap_err() })
                .await
                .unwrap()
        })
        .await;
    assert!(matches!(err, TenancyError::CentralScope));
}

#[tokio::test]
async fn future_ext_in_current_tenant() {
    let tenancy = Tenancy::builder(store(&["acme"])).build();

    // Outside a scope, it fails where the future is created.
    assert!(matches!(
        async {}.in_current_tenant(),
        Err(TenancyError::NoTenant)
    ));

    let seen = tenancy
        .run_by_id(&id("acme"), async {
            let mut set = tokio::task::JoinSet::new();
            for _ in 0..4 {
                set.spawn(
                    async { current().unwrap().id().clone() }
                        .in_current_tenant()
                        .unwrap(),
                );
            }
            set.join_all().await
        })
        .await
        .unwrap();

    assert!(seen.iter().all(|s| s == &id("acme")));
}

#[tokio::test]
async fn run_by_id_fails_for_unknown_tenant() {
    let tenancy = Tenancy::builder(store(&[])).build();
    let result = tenancy.run_by_id(&id("ghost"), async {}).await;
    assert!(matches!(result, Err(TenancyError::NotFound)));
}
