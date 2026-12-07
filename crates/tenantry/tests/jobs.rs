//! Background jobs: `TenantEnvelope` and `run_job`.

#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel, id, store};
use tenantry::{JobError, Tenancy, TenancyError, TenantEnvelope, TenantStore};

#[derive(Debug, Clone, PartialEq)]
struct SendInvoice {
    booking: u64,
}

#[tokio::test]
async fn capture_requires_a_tenant() {
    let err = TenantEnvelope::capture(SendInvoice { booking: 1 }).unwrap_err();
    assert!(matches!(err, TenancyError::NoTenant));

    let tenancy = Tenancy::builder(store(&["a"])).build();
    let err = tenancy
        .central(async { TenantEnvelope::capture(SendInvoice { booking: 1 }) })
        .await
        .unwrap_err();
    assert!(matches!(err, TenancyError::CentralScope));
}

#[tokio::test]
async fn jobs_run_in_a_fresh_scope_with_the_tenant_reloaded() {
    let store = store(&["acme", "globex"]);
    let tenancy = Tenancy::builder(store.clone()).build();

    let envelope = tenancy
        .run(hotel("acme"), async {
            TenantEnvelope::capture(SendInvoice { booking: 7 })
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(envelope.tenant, id("acme"));

    // The tenant changes after enqueueing: the worker sees the current data, not a stale copy.
    store.delete(&id("acme")).await.unwrap();
    store
        .insert(&Hotel {
            id: id("acme"),
            name: "Acme Renamed".into(),
        })
        .await
        .unwrap();

    // Two jobs back to back on the same worker task: nothing carries over between them.
    let first = tenancy
        .run_job(envelope, |job| async move {
            let hotel = tenantry::current_tenant::<Hotel>().unwrap();
            (hotel.name.clone(), job.booking)
        })
        .await
        .unwrap();
    assert_eq!(first, ("Acme Renamed".to_owned(), 7));
    assert!(tenantry::current().is_err(), "the job's scope ended");

    let second = tenancy
        .run_job(TenantEnvelope::new(id("globex"), ()), |()| async {
            tenantry::current_tenant::<Hotel>().unwrap().name.clone()
        })
        .await
        .unwrap();
    assert_eq!(second, "Hotel globex");
}

#[tokio::test]
async fn the_closure_itself_runs_inside_the_scope() {
    let tenancy = Tenancy::builder(store(&["a"])).build();
    // `f` reads the tenant synchronously, before returning its future.
    let seen = tenancy
        .run_job(TenantEnvelope::new(id("a"), ()), |()| {
            let id = tenantry::current().unwrap().id().clone();
            async move { id }
        })
        .await
        .unwrap();
    assert_eq!(seen, id("a"));
}

#[tokio::test]
async fn a_deleted_tenant_is_a_permanent_failure() {
    let tenancy = Tenancy::builder(store(&["a"])).build();
    let err = tenancy
        .run_job(TenantEnvelope::new(id("gone"), ()), |()| async {})
        .await
        .unwrap_err();
    assert!(matches!(&err, JobError::TenantGone(t) if t.as_str() == "gone"));
    assert!(err.is_permanent());
}
