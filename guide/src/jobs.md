# Fleets and background jobs

## Running code as every tenant

```rust,ignore
// Migrate every tenant, eight at a time.
let report = tenancy.for_each_tenant().concurrency(8).migrate(pools, &MIGRATOR).await?;

// Run code as every tenant.
let report = tenancy.for_each_tenant().run(|ctx| async move { /* ... */ Ok(()) }).await;
```

Each tenant runs in its own scope, with bounded concurrency. By default a failure stops new
tenants from starting; with `continue_on_error()` every tenant runs, and `report.failed()` lists
the ones that failed.

## Background jobs

The tenant context doesn't cross a queue. Capture the tenant id with the job, and run the job in
a fresh scope in the worker:

```rust,ignore
let envelope = TenantEnvelope::capture(SendInvoice { booking: 42 })?; // in a request
tenancy.run_job(envelope, send_invoice).await?;                       // in the worker
```

The worker loads the tenant from the store again, so a job for a tenant deleted in the meantime
fails instead of running with stale data.

## Spawning tasks

The context lives in a Tokio task-local, which `tokio::spawn` doesn't carry. Use
`tenantry::spawn`, `tenantry::spawn_blocking`, or `.in_current_tenant()` on a future, to run new
tasks as the current tenant.

`Tenancy` starts tasks of its own too: `create` runs the `Created` listeners in one, so a creation
that has started finishes even if the caller is cancelled, and a fleet run gives each tenant one.
They carry the tenant scope. If your framework keeps its own context in task-locals as well, have
`Tenancy` start them with the framework's spawn function, so listeners and fleet work run inside
it:

```rust,ignore
let tenancy = Tenancy::builder(store)
    .spawner(|task| my_framework::spawn(task))
    .build();
```

`tenantry-laravel` provides one: `.spawner(tenantry_laravel::spawn)`.
