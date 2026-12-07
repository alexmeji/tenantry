//! Fleet runs: `for_each_tenant`.

#![allow(clippy::unwrap_used)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{EventLog, Hotel, Marker, Recording, Trace, id, store};
use tenantry::fleet::Outcome;
use tenantry::{Tenancy, TenantId};

fn ids(n: usize) -> Vec<String> {
    (0..n).map(|i| format!("t{i:02}")).collect()
}

fn tenancy(n: usize) -> Tenancy<tenantry::InMemoryStore<Hotel>> {
    let ids = ids(n);
    let refs: Vec<&str> = ids.iter().map(String::as_str).collect();
    Tenancy::builder(store(&refs))
        .bootstrapper(Recording {
            name: "db",
            trace: Trace::default(),
            fail: false,
        })
        .build()
}

#[tokio::test(flavor = "multi_thread")]
async fn runs_every_tenant_in_its_own_scope_with_bounded_concurrency() {
    let tenancy = tenancy(20);
    let (running, peak) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));

    let report = tenancy
        .for_each_tenant()
        .concurrency(3)
        .run({
            let (running, peak) = (Arc::clone(&running), Arc::clone(&peak));
            move |ctx| {
                let (running, peak) = (Arc::clone(&running), Arc::clone(&peak));
                async move {
                    let now = running.fetch_add(1, Ordering::SeqCst) + 1;
                    peak.fetch_max(now, Ordering::SeqCst);
                    tokio::time::sleep(Duration::from_millis(10)).await;
                    // The scope is the tenant's, with bootstrappers applied, across awaits.
                    let current = tenantry::current()?;
                    assert_eq!(current.id(), ctx.id());
                    assert_eq!(current.get::<Marker>()?.0, "db");
                    running.fetch_sub(1, Ordering::SeqCst);
                    Ok(current.id().to_string())
                }
            }
        })
        .await;

    assert!(report.is_success());
    assert_eq!(peak.load(Ordering::SeqCst), 3);
    let done: Vec<&String> = report.succeeded().map(|(_, v)| v).collect();
    assert_eq!(done.len(), 20);
    // Sorted by id.
    assert_eq!(done.first().map(|s| s.as_str()), Some("t00"));
    // Each result came from the right tenant.
    assert!(report.succeeded().all(|(id, v)| id.as_str() == v));
}

#[tokio::test]
async fn each_runs_without_initializing_tenancy() {
    // A listener that vetoes initialization (maintenance mode) doesn't stop `each`.
    let tenancy = Tenancy::builder(store(&["a", "b"]))
        .listener(EventLog {
            trace: Trace::default(),
            reject: &["initializing"],
        })
        .build();

    let report = tenancy
        .for_each_tenant()
        .each(|hotel: Hotel| async move {
            assert!(tenantry::current().is_err(), "no tenant scope in `each`");
            Ok(hotel.name)
        })
        .await;
    assert!(report.is_success());

    // ...while `run` reports the veto as a failure.
    let report = tenancy
        .for_each_tenant()
        .continue_on_error()
        .run(|_| async { Ok(()) })
        .await;
    assert_eq!(report.failed().count(), 2);
}

#[tokio::test(flavor = "multi_thread")]
async fn fail_fast_skips_the_rest_and_continue_on_error_does_not() {
    let tenancy = tenancy(10);
    let job = |ctx: tenantry::TenantContext| async move {
        if ctx.id().as_str() == "t00" {
            return Err("first tenant fails".into());
        }
        Ok(())
    };

    // Concurrency 1 makes the order deterministic: t00 fails first.
    let report = tenancy.for_each_tenant().concurrency(1).run(job).await;
    assert!(!report.is_success());
    assert_eq!(report.failed().count(), 1);
    assert_eq!(report.skipped().count(), 9);

    let report = tenancy
        .for_each_tenant()
        .concurrency(1)
        .continue_on_error()
        .run(job)
        .await;
    assert_eq!(report.failed().count(), 1);
    assert_eq!(report.succeeded().count(), 9);
    assert_eq!(report.skipped().count(), 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_panic_fails_one_tenant_not_the_run() {
    let tenancy = tenancy(4);
    let report = tenancy
        .for_each_tenant()
        .continue_on_error()
        .run(|ctx| async move {
            assert!(ctx.id().as_str() != "t01", "boom");
            Ok(())
        })
        .await;
    let failed: Vec<(&TenantId, String)> =
        report.failed().map(|(i, e)| (i, e.to_string())).collect();
    assert_eq!(failed, vec![(&id("t01"), "the task panicked".to_owned())]);
    assert_eq!(report.succeeded().count(), 3);
}

#[tokio::test]
async fn only_runs_the_given_tenants_and_reports_unknown_ones() {
    let tenancy = tenancy(5);
    let report = tenancy
        .for_each_tenant()
        .only([id("t03"), id("ghost"), id("t01")])
        .continue_on_error()
        .each(|hotel: Hotel| async move { Ok(hotel.id) })
        .await;

    let ok: Vec<&str> = report.succeeded().map(|(i, _)| i.as_str()).collect();
    assert_eq!(ok, ["t01", "t03"]);
    let failed: Vec<&str> = report.failed().map(|(i, _)| i.as_str()).collect();
    assert_eq!(failed, ["ghost"]);
    assert!(matches!(report.outcomes[0].result, Outcome::Failed(_)));
}
