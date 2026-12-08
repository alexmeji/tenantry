//! Bootstrappers, events, rollback, panics and cancellation.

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
