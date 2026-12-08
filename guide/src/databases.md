# Databases and ORMs

## sqlx

`TenantDb::current()?` is the current tenant's database handle, also available as the `Db`
extractor. `acquire()` and `begin()` give a connection or transaction bound to the tenant, and
`pool()` gives a pool whose every connection is bound to it.

## SeaORM and other sqlx-based ORMs

Hand the ORM the pool from `TenantDb::current()?.pool()`. Entities need no tenant column or
filter: the connection itself is the tenant's. See
[`examples/seaorm.rs`](https://github.com/alexmeji/tenantry/blob/main/examples/seaorm.rs), which
runs unchanged on all three strategies.

## Diesel

`tenantry-diesel` supports schema per tenant and row-level isolation on PostgreSQL, with
diesel-async:

```rust,ignore
let pool = TenantPool::schema(&url, "tenant_")?.max_size(16).build().await?;

// Inside a tenant scope:
let names: Vec<String> = pool
    .transaction(async |conn| Ok::<_, Error>(rooms::table.select(rooms::name).load(conn).await?))
    .await?;
```

A transaction that finds every connection in use waits up to `acquire_timeout` (default 5
seconds), then fails with `Error::Exhausted`: answer it with a 503.

Every tenant query runs in a transaction that sets the tenant with a transaction-local setting,
so nothing outlives it: not a commit, a rollback, or a dropped future. For database per tenant,
use `tenantry-sqlx`, which budgets connections across per-tenant pools.

## Provisioning and migrations

`Provisioner` creates a tenant's database or schema and runs your migrations when
`Tenancy::create` adds a tenant. With `deprovision_on_delete()` it drops them when the tenant is
deleted. To migrate every existing tenant, see [Fleets and background jobs](jobs.md).
