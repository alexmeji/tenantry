//! Metrics are recorded through the `metrics` facade.

#![allow(clippy::unwrap_used)]

mod common;

use std::collections::HashMap;

use common::hotel;
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use tenantry_sqlx::Error;
use tenantry_sqlx::metrics as names;
use tenantry_sqlx::sqlite::{Isolation, TenantPools};

#[test]
fn pool_builds_evictions_and_exhaustion_are_counted() {
    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    let dir = std::env::temp_dir().join(format!("tenantry-metrics-{}", common::unique_prefix()));

    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            // Room for one pool: a second tenant evicts the first, a third while one is leased
            // gives up.
            let pools = TenantPools::builder()
                .directory(&dir)
                .database_prefix("t_")
                .global_max_connections(1)
                .per_tenant_max_connections(1)
                .acquire_timeout(std::time::Duration::from_millis(200))
                .build()
                .unwrap();
            let isolation = Isolation::from(pools.clone());
            for id in ["alpha", "beta"] {
                isolation.provision(&hotel(id)).await.unwrap();
            }
            drop(pools.lease(&hotel("alpha")).await.unwrap());
            let beta = pools.lease(&hotel("beta")).await.unwrap();
            assert!(matches!(
                pools.lease(&hotel("alpha")).await,
                Err(Error::Exhausted)
            ));
            drop(beta);
            // Let the evicted pool finish closing in the background.
            tokio::time::sleep(std::time::Duration::from_millis(100)).await;
        });
    });
    let _ = std::fs::remove_dir_all(&dir);

    let values: HashMap<String, DebugValue> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .map(|(key, _, _, value)| (key.key().name().to_owned(), value))
        .collect();
    let counter = |name: &str| match values.get(name) {
        Some(DebugValue::Counter(n)) => *n,
        other => panic!("{name}: {other:?}"),
    };
    assert_eq!(counter(names::POOL_BUILDS), 2);
    assert_eq!(counter(names::POOL_EVICTIONS), 1);
    assert_eq!(counter(names::BUDGET_EXHAUSTED), 1);
    assert!(
        matches!(values.get(names::POOLS_LIVE), Some(DebugValue::Gauge(g)) if g.into_inner() == 1.0)
    );
    assert!(
        matches!(values.get(names::POOL_BUILD_SECONDS), Some(DebugValue::Histogram(h)) if h.len() == 2)
    );
}
