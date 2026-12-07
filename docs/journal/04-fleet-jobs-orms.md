# 04 — Any ORM, the whole fleet, and background jobs

*2026-12-07 · Milestone 4*

## What was done

- **Isolation that doesn't depend on an ORM.** We split the PostgreSQL logic in two:
  - `tenantry-postgres` holds the rules: the database and schema names, the SQL of each
    isolation strategy, and the Row-Level Security policies. It has no driver dependency.
  - `tenantry-sqlx` executes that SQL with sqlx.

  The shared-database pools now apply the tenant themselves, so anything that takes a pool is
  isolated: plain sqlx, SeaORM, or another library. The [`seaorm`](../../examples/seaorm.rs)
  example uses a plain SeaORM entity, with no tenant column and no tenant filter, and runs
  unchanged on all three strategies.
- **Fleet operations.** `tenancy.for_each_tenant()` is our version of Laravel tenancy's `fleet run`
  and `fleet migrate`:
  - bounded concurrency;
  - `--tenants=`-style filtering;
  - fail-fast or continue-on-error;
  - a report for each tenant.

  The [`fleet`](../../examples/fleet.rs) example migrates five tenant databases under a
  connection budget that only fits two at a time. Pools get evicted and rebuilt as the run moves
  through the fleet.
- **Background jobs.** A `TenantEnvelope` puts the tenant id in the queue next to the job.
  `run_job` reloads the tenant on the worker and runs the job in a fresh scope. The
  [`jobs`](../../examples/jobs.rs) example uses a JSON queue and shows three cases: a deleted
  tenant, back-to-back jobs for different tenants, and a forged payload.
- **Axum extractors:** `CurrentTenant<T>`, `Option<CurrentTenant<T>>` and `Db`.
- **Tests:** 111 in total, all against real PostgreSQL where a database is involved.

## The hard decision

**Should each ORM get its own integration?**

The obvious design was one feature flag per ORM (`seaorm`, `diesel`, …), each hooking into
that ORM's query layer, the way Laravel tenancy hooks Eloquent. We decided against it. A query-layer
integration has to be written once per ORM, and each copy is another place to get isolation
wrong. Laravel tenancy's single-database mode shows the risk: raw queries and `unique` rules slip past the
ORM scope.

So isolation lives in the connection. A connection handed to tenant A *is* tenant A's: its own
database, a `search_path` set to A's schema, or a Row-Level Security setting. Whatever runs SQL on
it is isolated, whether it knows about tenants or not.

The open question was how a plain `PgPool`, handed to an ORM, could know which tenant is asking.
The answer was in sqlx's source. Pool hooks run inside the future of the task that acquires the
connection, so they can read that task's tenant context. Each pool has three hooks:

- one sets the tenant when the pool opens a new connection;
- one sets it when the pool hands out an idle connection;
- one clears it when a connection goes back.

Idle connections never carry a tenant. So a task without a tenant gets a connection without one,
and fails closed. It never gets another tenant's connection.

## What we learned

- **Read the dependency's source before designing on top of it.** Four details came straight
  from sqlx's pool code:
  - the hooks run in the caller's task;
  - `before_acquire` only runs for idle connections;
  - `try_acquire` skips the hooks;
  - a failing `after_connect` is retried until the timeout, so a hook must never *reject*,
    only set or clear.

  None of this is in the docs' headlines.
- **Migrations must not depend on the application's lifecycle.** `fleet run` initializes each
  tenant like a request would. Migrations deliberately don't: a maintenance-mode listener that
  blocks initialization would otherwise block the migration that ends the maintenance.
- **A panic in one tenant shouldn't stop the fleet.** Each tenant runs in its own task, so a panic
  becomes that tenant's failure in the report.
- **Rust's orphan rule shapes APIs.** A third crate can't implement axum's extractor trait for
  `tenantry-sqlx`'s `TenantDb`, so the extractor is a small wrapper, `Db(db)`. That's the same
  pattern as axum's own `Json(value)`.
- **Mutation testing caught a bug in our mutation testing.** The first round reported zero
  failures for every mutant. That was too good to be true: the script passed `--test fleet` to
  cargo as a single argument, so no tests ran. Every mutant failed once the script was fixed.
  Now we check that the tests actually ran.
