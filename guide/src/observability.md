# Observability

## Tracing

Everything that runs inside a tenant scope is inside a `tenant` span with the tenant id as a
field, so logs from any library carry it. Rejected requests log why at `debug` (unknown tenant,
denied) or `error` (store failures, wiring bugs); the client only ever sees a status code.

## Metrics

With the `metrics` feature, `tenantry-sqlx`, `tenantry-tower` and `tenantry-actix` record through
the [`metrics`](https://docs.rs/metrics) facade. Install any recorder (Prometheus, StatsD,
OpenTelemetry) and they appear:

| Name | Kind | Meaning |
|---|---|---|
| `tenantry_requests_total` | counter | Requests by `outcome`: `tenant`, `no_tenant`, `not_found`, `forbidden`, `unauthorized`, `unavailable`, `error` |
| `tenantry_pool_builds_total` | counter | Tenant pools built |
| `tenantry_pool_build_seconds` | histogram | Time to build a tenant pool, budget wait included |
| `tenantry_pool_evictions_total` | counter | Tenant pools closed to free budget or for being idle |
| `tenantry_pools_live` | gauge | Tenant pools open |
| `tenantry_budget_available` | gauge | Connection budget not reserved |
| `tenantry_budget_exhausted_total` | counter | Leases that gave up with `Exhausted` |
| `tenantry_tenant_busy_total` | counter | Shared-pool checkouts that gave up with `TenantBusy` |
| `tenantry_shared_connections_closed_total` | counter | Shared connections closed on release, by `reason` |

No metric has a tenant label: with many tenants that would be unbounded cardinality. Use the
`tenant` span for per-tenant detail.

What to alert on: a rising `budget_exhausted_total` means the budget is too small for the number
of tenants active at once; a high eviction rate with a full budget means pools are rebuilt
constantly (consider `lease_per_connection()` or a larger budget); any `forbidden` you didn't
expect deserves a look at the authorizer's logs.
