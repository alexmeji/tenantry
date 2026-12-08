//! Metrics, recorded through the [`metrics`](https://docs.rs/metrics) facade when the `metrics`
//! feature is on: install any recorder (Prometheus, StatsD, OpenTelemetry...) and they appear.
//!
//! No metric carries a tenant label: with many tenants that would be unbounded cardinality. Use
//! the `tenant` tracing span for per-tenant detail.
//!
//! | Name | Kind | Meaning |
//! |---|---|---|
//! | `tenantry_pool_builds_total` | counter | Tenant pools built (database per tenant). |
//! | `tenantry_pool_build_seconds` | histogram | Time to build a tenant pool, budget wait included. |
//! | `tenantry_pool_evictions_total` | counter | Tenant pools closed to free budget or for being idle. |
//! | `tenantry_pools_live` | gauge | Tenant pools open. |
//! | `tenantry_budget_available` | gauge | Connection budget not reserved by any pool. |
//! | `tenantry_budget_exhausted_total` | counter | Leases that gave up with `Error::Exhausted`. |
//! | `tenantry_tenant_busy_total` | counter | Shared-pool checkouts that gave up with `Error::TenantBusy`. |
//! | `tenantry_shared_connections_closed_total` | counter | Shared connections closed on release because they couldn't be cleaned (label `reason`: `session_state` or `error`). |

/// Counter: tenant pools built.
pub const POOL_BUILDS: &str = "tenantry_pool_builds_total";
/// Histogram (seconds): time to build a tenant pool.
pub const POOL_BUILD_SECONDS: &str = "tenantry_pool_build_seconds";
/// Counter: tenant pools evicted.
pub const POOL_EVICTIONS: &str = "tenantry_pool_evictions_total";
/// Gauge: tenant pools open.
pub const POOLS_LIVE: &str = "tenantry_pools_live";
/// Gauge: connection budget not reserved.
pub const BUDGET_AVAILABLE: &str = "tenantry_budget_available";
/// Counter: leases that failed with `Exhausted`.
pub const BUDGET_EXHAUSTED: &str = "tenantry_budget_exhausted_total";
/// Counter: shared-pool checkouts that failed with `TenantBusy`.
pub const TENANT_BUSY: &str = "tenantry_tenant_busy_total";
/// Counter: shared connections closed on release (label `reason`).
pub const SHARED_CONNECTIONS_CLOSED: &str = "tenantry_shared_connections_closed_total";

#[cfg(feature = "metrics")]
mod record {
    pub(crate) fn count(name: &'static str) {
        metrics::counter!(name).increment(1);
    }
    pub(crate) fn count_with(name: &'static str, label: &'static str, value: &'static str) {
        metrics::counter!(name, label => value).increment(1);
    }
    pub(crate) fn gauge_add(name: &'static str, delta: f64) {
        metrics::gauge!(name).increment(delta);
    }
    pub(crate) fn gauge_set(name: &'static str, value: f64) {
        metrics::gauge!(name).set(value);
    }
    pub(crate) fn seconds(name: &'static str, since: std::time::Instant) {
        metrics::histogram!(name).record(since.elapsed().as_secs_f64());
    }
}

#[cfg(not(feature = "metrics"))]
#[allow(clippy::missing_const_for_fn)]
mod record {
    pub(crate) fn count(_name: &'static str) {}
    pub(crate) fn count_with(_name: &'static str, _label: &'static str, _value: &'static str) {}
    pub(crate) fn gauge_add(_name: &'static str, _delta: f64) {}
    pub(crate) fn gauge_set(_name: &'static str, _value: f64) {}
    pub(crate) fn seconds(_name: &'static str, _since: std::time::Instant) {}
}

pub(crate) use record::{count, count_with, gauge_add, gauge_set, seconds};
