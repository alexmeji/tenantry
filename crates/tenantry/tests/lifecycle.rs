//! Bootstrappers, events, rollback, panics and cancellation.

#![allow(clippy::unwrap_used)]

mod common;

use std::time::Duration;

use common::{EventLog, Marker, Recording, Trace, hotel, id, store};
use tenantry::{Tenancy, TenancyError, TenantStore, current};

fn recording(name: &'static str, trace: &Trace, fail: bool) -> Recording {
    Recording {
        name,
        trace: trace.clone(),
        fail,
    }
}

fn log(trace: &Trace, reject: &'static [&'static str]) -> EventLog {
    EventLog {
        trace: trace.clone(),
        reject,
    }
}

#[tokio::test]
async fn full_lifecycle_order() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(recording("db", &trace, false))
        .bootstrapper(recording("cache", &trace, false))
        .listener(log(&trace, &[]))
        .build();

    let t = trace.clone();
    tenancy
        .run_by_id(&id("acme"), async move {
            t.push("work");
            let ctx = current().unwrap();
            assert_eq!(ctx.get::<Marker>().unwrap().0, "cache");
        })
        .await
        .unwrap();

    assert_eq!(
        trace.entries(),
        [
            "event initializing acme",
            "bootstrap db acme",
            "bootstrap cache acme",
            "event initialized acme",
            "work",
            "event ending acme Completed",
            "revert cache acme",
            "revert db acme",
            "event ended acme Completed",
        ]
    );
}

#[tokio::test]
async fn failing_bootstrapper_reverts_the_ones_before_it() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(recording("a", &trace, false))
        .bootstrapper(recording("b", &trace, false))
        .bootstrapper(recording("c", &trace, true))
        .bootstrapper(recording("d", &trace, false))
        .build();

    let t = trace.clone();
    let result = tenancy
        .run_by_id(&id("acme"), async move { t.push("work") })
        .await;

    assert!(matches!(result, Err(TenancyError::Bootstrap { .. })));
    assert_eq!(
        trace.entries(),
        [
            "bootstrap a acme",
            "bootstrap b acme",
            "bootstrap c acme",
            "revert b acme",
            "revert a acme",
        ]
    );
}

#[tokio::test]
async fn missing_resource_is_an_error() {
    let tenancy = Tenancy::builder(store(&["acme"])).build();
    tenancy
        .run_by_id(&id("acme"), async {
            assert!(matches!(
                current().unwrap().get::<Marker>(),
                Err(TenancyError::MissingResource { .. })
            ));
        })
        .await
        .unwrap();
}

#[tokio::test]
async fn initializing_listener_can_veto() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(recording("db", &trace, false))
        .listener(log(&trace, &["initializing"]))
        .build();

    let result = tenancy
        .run_by_id(&id("acme"), async { unreachable!() })
        .await;

    assert!(matches!(
        result,
        Err(TenancyError::Listener {
            event: "initializing",
            ..
        })
    ));
    assert_eq!(trace.entries(), ["event initializing acme"]);
}

#[tokio::test]
async fn non_blocking_listener_errors_do_not_fail_the_operation() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .listener(log(&trace, &["initialized", "ended"]))
        .listener(log(&trace, &[]))
        .build();

    let out = tenancy.run_by_id(&id("acme"), async { 7 }).await.unwrap();
    assert_eq!(out, 7);
    // The second listener still saw every event.
    assert_eq!(
        trace
            .entries()
            .iter()
            .filter(|e| e.starts_with("event ended"))
            .count(),
        2
    );
}

#[tokio::test]
async fn panic_ends_tenancy_then_resumes() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(recording("db", &trace, false))
        .listener(log(&trace, &[]))
        .build();

    let t = tenancy.clone();
    let join = tokio::spawn(async move {
        t.run_by_id(&id("acme"), async { panic!("handler bug") })
            .await
    });
    let err = join.await.unwrap_err();

    assert!(err.is_panic());
    let entries = trace.entries();
    assert!(entries.contains(&"revert db acme".to_owned()));
    assert!(entries.contains(&"event ended acme Panicked".to_owned()));
}

#[tokio::test]
async fn cancellation_ends_tenancy_in_the_background() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(recording("db", &trace, false))
        .listener(log(&trace, &[]))
        .build();

    let t = tenancy.clone();
    let task = tokio::spawn(async move {
        t.run_by_id(&id("acme"), tokio::time::sleep(Duration::from_secs(60)))
            .await
    });
    tokio::time::sleep(Duration::from_millis(20)).await;
    task.abort();
    assert!(task.await.unwrap_err().is_cancelled());

    // Teardown runs on a spawned task; give it a moment.
    for _ in 0..50 {
        if trace
            .entries()
            .iter()
            .any(|e| e == "event ended acme Cancelled")
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let entries = trace.entries();
    assert!(
        entries.contains(&"revert db acme".to_owned()),
        "{entries:?}"
    );
    assert!(
        entries.contains(&"event ended acme Cancelled".to_owned()),
        "{entries:?}"
    );
}

#[tokio::test]
async fn create_and_delete_fire_events() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&[]))
        .listener(log(&trace, &[]))
        .build();

    tenancy.create(hotel("acme")).await.unwrap();
    assert!(tenancy.store().find(&id("acme")).await.unwrap().is_some());

    tenancy.delete(&id("acme")).await.unwrap();
    assert!(tenancy.store().find(&id("acme")).await.unwrap().is_none());

    assert_eq!(
        trace.entries(),
        [
            "event creating acme",
            "event created acme",
            "event deleting acme",
            "event deleted acme",
        ]
    );
}

#[tokio::test]
async fn create_rolls_back_when_created_listener_fails() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&[]))
        .listener(log(&trace, &["created"]))
        .build();

    let result = tenancy.create(hotel("acme")).await;

    assert!(matches!(
        result,
        Err(TenancyError::Listener {
            event: "created",
            ..
        })
    ));
    assert!(
        tenancy.store().find(&id("acme")).await.unwrap().is_none(),
        "a tenant whose provisioning failed must not exist"
    );
}

#[tokio::test]
async fn creating_listener_can_veto_before_insert() {
    let tenancy = Tenancy::builder(store(&[]))
        .listener(log(&Trace::default(), &["creating"]))
        .build();

    assert!(tenancy.create(hotel("acme")).await.is_err());
    assert!(tenancy.store().find(&id("acme")).await.unwrap().is_none());
}

#[tokio::test]
async fn create_rejects_duplicates() {
    let tenancy = Tenancy::builder(store(&["acme"])).build();
    assert!(matches!(
        tenancy.create(hotel("acme")).await,
        Err(TenancyError::Store(tenantry::StoreError::AlreadyExists(_)))
    ));
}

#[tokio::test]
async fn deleting_listener_can_veto() {
    let tenancy = Tenancy::builder(store(&["acme"]))
        .listener(log(&Trace::default(), &["deleting"]))
        .build();

    assert!(tenancy.delete(&id("acme")).await.is_err());
    assert!(tenancy.store().find(&id("acme")).await.unwrap().is_some());
}

#[tokio::test]
async fn delete_unknown_tenant_is_not_found() {
    let tenancy = Tenancy::builder(store(&[])).build();
    assert!(matches!(
        tenancy.delete(&id("ghost")).await,
        Err(TenancyError::NotFound)
    ));
}

/// A `Created` listener that takes a while, like provisioning a database.
struct SlowProvisioning {
    fail: bool,
    finished: std::sync::Arc<std::sync::atomic::AtomicBool>,
}

impl tenantry::Listener for SlowProvisioning {
    async fn handle(&self, event: &tenantry::TenancyEvent<'_>) -> Result<(), tenantry::BoxError> {
        if let tenantry::TenancyEvent::Created { .. } = event {
            tokio::time::sleep(Duration::from_millis(200)).await;
            self.finished
                .store(true, std::sync::atomic::Ordering::SeqCst);
            if self.fail {
                return Err("provisioning failed".into());
            }
        }
        Ok(())
    }
}

#[tokio::test]
async fn a_cancelled_create_still_finishes_or_rolls_back() {
    for fail in [false, true] {
        let finished = std::sync::Arc::default();
        let tenancy = Tenancy::builder(store(&[]))
            .listener(SlowProvisioning {
                fail,
                finished: std::sync::Arc::clone(&finished),
            })
            .build();

        // The caller gives up mid-provisioning, as a disconnected client would.
        let cancelled =
            tokio::time::timeout(Duration::from_millis(50), tenancy.create(hotel("acme"))).await;
        assert!(cancelled.is_err());
        tokio::time::sleep(Duration::from_millis(400)).await;

        assert!(
            finished.load(std::sync::atomic::Ordering::SeqCst),
            "provisioning was cut short"
        );
        let stored = tenancy.store().find(&id("acme")).await.unwrap().is_some();
        // Stored if and only if provisioning succeeded: never a tenant without its resources.
        assert_eq!(stored, !fail);
    }
}

/// Records the name before and after an update.
struct Renames(Trace);

impl tenantry::Listener for Renames {
    async fn handle(&self, event: &tenantry::TenancyEvent<'_>) -> Result<(), tenantry::BoxError> {
        if let tenantry::TenancyEvent::Updating { previous, tenant }
        | tenantry::TenancyEvent::Updated { previous, tenant } = event
        {
            let name = |t: &dyn tenantry::AnyTenant| {
                t.downcast_ref::<common::Hotel>().unwrap().name.clone()
            };
            self.0.push(format!(
                "{}: {} -> {}",
                event.name(),
                name(*previous),
                name(*tenant)
            ));
        }
        Ok(())
    }
}

fn renamed(s: &str, name: &str) -> common::Hotel {
    common::Hotel {
        name: name.into(),
        ..hotel(s)
    }
}

#[tokio::test]
async fn update_fires_events_with_both_versions() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .listener(log(&trace, &[]))
        .listener(Renames(trace.clone()))
        .build();

    tenancy
        .update(renamed("acme", "Acme Resort"))
        .await
        .unwrap();

    assert_eq!(
        tenancy
            .store()
            .find(&id("acme"))
            .await
            .unwrap()
            .unwrap()
            .name,
        "Acme Resort"
    );
    assert_eq!(
        trace.entries(),
        [
            "event updating acme",
            "updating: Hotel acme -> Acme Resort",
            "event updated acme",
            "updated: Hotel acme -> Acme Resort",
        ]
    );
}

#[tokio::test]
async fn updating_listener_can_veto() {
    let tenancy = Tenancy::builder(store(&["acme"]))
        .listener(log(&Trace::default(), &["updating"]))
        .build();

    assert!(matches!(
        tenancy.update(renamed("acme", "Acme Resort")).await,
        Err(TenancyError::Listener {
            event: "updating",
            ..
        })
    ));
    assert_eq!(
        tenancy
            .store()
            .find(&id("acme"))
            .await
            .unwrap()
            .unwrap()
            .name,
        "Hotel acme"
    );
}

#[tokio::test]
async fn an_updated_listener_failure_does_not_undo_the_update() {
    let tenancy = Tenancy::builder(store(&["acme"]))
        .listener(log(&Trace::default(), &["updated"]))
        .build();

    tenancy
        .update(renamed("acme", "Acme Resort"))
        .await
        .unwrap();
    assert_eq!(
        tenancy
            .store()
            .find(&id("acme"))
            .await
            .unwrap()
            .unwrap()
            .name,
        "Acme Resort"
    );
}

#[tokio::test]
async fn update_unknown_tenant_is_not_found() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&[]))
        .listener(log(&trace, &[]))
        .build();
    assert!(matches!(
        tenancy.update(hotel("ghost")).await,
        Err(TenancyError::NotFound)
    ));
    assert!(
        trace.entries().is_empty(),
        "no events for a tenant that doesn't exist"
    );
}

/// A store written before `update` existed.
struct OldStore(tenantry::InMemoryStore<common::Hotel>);

impl TenantStore for OldStore {
    type Tenant = common::Hotel;

    async fn find(
        &self,
        id: &tenantry::TenantId,
    ) -> Result<Option<common::Hotel>, tenantry::StoreError> {
        self.0.find(id).await
    }
    async fn find_by_domain(
        &self,
        domain: &str,
    ) -> Result<Option<common::Hotel>, tenantry::StoreError> {
        self.0.find_by_domain(domain).await
    }
    fn all(
        &self,
    ) -> impl futures_core::Stream<Item = Result<common::Hotel, tenantry::StoreError>> + Send + '_
    {
        self.0.all()
    }
    async fn insert(&self, tenant: &common::Hotel) -> Result<(), tenantry::StoreError> {
        self.0.insert(tenant).await
    }
    async fn delete(&self, id: &tenantry::TenantId) -> Result<bool, tenantry::StoreError> {
        self.0.delete(id).await
    }
}

#[tokio::test]
async fn a_store_without_update_says_so() {
    let tenancy = Tenancy::builder(OldStore(store(&["acme"]))).build();
    assert!(matches!(
        tenancy.update(renamed("acme", "Acme Resort")).await,
        Err(TenancyError::Store(tenantry::StoreError::Unsupported(
            "update"
        )))
    ));
}

#[tokio::test]
async fn a_cached_store_forgets_an_updated_tenant() {
    let inner = store(&["acme"]);
    let cached = tenantry::CachedStore::new(inner.clone(), Duration::from_secs(3600));
    let tenancy = Tenancy::builder(cached.clone()).build();
    assert_eq!(
        cached.find(&id("acme")).await.unwrap().unwrap().name,
        "Hotel acme"
    );

    // Through the cache itself.
    tenancy
        .update(renamed("acme", "Acme Resort"))
        .await
        .unwrap();
    assert_eq!(
        cached.find(&id("acme")).await.unwrap().unwrap().name,
        "Acme Resort"
    );

    // Through another handle, with the cache listening.
    let other = Tenancy::builder(inner).listener(cached.clone()).build();
    other.update(renamed("acme", "Acme Spa")).await.unwrap();
    assert_eq!(
        cached.find(&id("acme")).await.unwrap().unwrap().name,
        "Acme Spa"
    );
}

tokio::task_local! {
    /// Stands in for a framework's own context, which a plain `tokio::spawn` would lose.
    static FRAMEWORK: &'static str;
}

/// Records the framework context its `Created` listener runs in.
struct SeesFramework(std::sync::Arc<std::sync::Mutex<Vec<Option<&'static str>>>>);

impl tenantry::Listener for SeesFramework {
    async fn handle(&self, event: &tenantry::TenancyEvent<'_>) -> Result<(), tenantry::BoxError> {
        if matches!(event, tenantry::TenancyEvent::Created { .. }) {
            self.0.lock().unwrap().push(FRAMEWORK.try_with(|f| *f).ok());
        }
        Ok(())
    }
}

/// `Tenancy` starts its own tasks (a creation's `Created` listeners, each tenant of a fleet run)
/// with the configured spawner, so a framework's task-locals reach listeners and fleet work.
#[tokio::test]
async fn the_spawner_starts_creation_and_fleet_tasks() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex};

    let spawned = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(Mutex::new(Vec::new()));
    let tenancy = Tenancy::builder(store(&["globex"]))
        .spawner({
            let spawned = Arc::clone(&spawned);
            move |task| {
                spawned.fetch_add(1, Ordering::SeqCst);
                let framework = FRAMEWORK.get();
                tokio::spawn(FRAMEWORK.scope(framework, task))
            }
        })
        .listener(SeesFramework(Arc::clone(&seen)))
        .build();

    FRAMEWORK
        .scope("laravel", async {
            tenancy.create(hotel("acme")).await.unwrap();
            assert_eq!(spawned.load(Ordering::SeqCst), 1);
            assert_eq!(*seen.lock().unwrap(), [Some("laravel")]);

            let report = tenancy
                .for_each_tenant()
                .each(|_tenant| async move {
                    Ok::<_, tenantry::BoxError>(FRAMEWORK.try_with(|f| *f).ok())
                })
                .await;
            assert!(report.is_success());
            assert!(
                report
                    .succeeded()
                    .all(|(_, framework)| *framework == Some("laravel"))
            );
            // One task per tenant: globex and acme.
            assert_eq!(spawned.load(Ordering::SeqCst), 3);
        })
        .await;
}
