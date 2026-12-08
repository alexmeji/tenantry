# tenantry with Diesel

A step-by-step guide to multi-tenant queries with [Diesel](https://diesel.rs) (through
`diesel-async`) on PostgreSQL. [`tenantry-diesel`](../../crates/tenantry-diesel) gives you a pool
whose `transaction` runs as the current tenant: a schema per tenant, or shared tables under
Row-Level Security.

## How it fits in

```mermaid
sequenceDiagram
    participant H as Your handler or job
    participant P as TenantPool
    participant D as PostgreSQL

    Note over H: inside a tenant scope<br/>(TenancyLayer, Tenancy::run)
    H->>P: pool.transaction(|conn| ...)
    P->>D: BEGIN
    P->>D: set_config(search_path or tenantry.tenant_id, acme, local)
    P->>H: your Diesel queries on conn
    H->>D: SELECT ... (only acme's data)
    P->>D: COMMIT (or ROLLBACK on error)
    Note over D: the setting ends with the transaction,<br/>the connection goes back clean
```

## 1. Dependencies

```toml
[dependencies]
diesel = { version = "2.4", features = ["postgres"] }
diesel-async = { version = "0.10", features = ["postgres", "deadpool"] }
tenantry = "0.2"
tenantry-diesel = "0.2"
tenantry-tower = "0.2" # or tenantry-actix, for the request scope
```

## 2. Pick a strategy and build the pool

Schema per tenant: hotel `acme` uses schema `hotel_acme`.

```rust
use tenantry_diesel::TenantPool;

let pool = TenantPool::schema(&url, "hotel_")?
    .extra_search_path(["public"]) // optional: shared extensions
    .max_size(16)
    .build()
    .await?;
```

Row-level: one set of tables with a tenant column, filtered by Row-Level Security.

```rust
let pool = TenantPool::row_level(&url).max_size(16).build().await?;
```

When all `max_size` connections are in use, `transaction` waits up to `acquire_timeout` (5 seconds
by default, `.acquire_timeout(Duration::from_secs(2))` to change it) and then fails with
`Error::Exhausted`, which a handler usually answers with `503 Service Unavailable`.

`build` refuses a role that bypasses Row-Level Security (a superuser, or `BYPASSRLS`). Create the
policies with `tenantry_postgres::rls::policy_sql("rooms", "tenant_id", "text")`, and check that
none is missing with `tenantry_postgres::rls::AUDIT_SQL`.

## 3. Query as the current tenant

```rust
use diesel::prelude::*;
use diesel_async::RunQueryDsl;
use tenantry_diesel::Error;

diesel::table! { rooms (id) { id -> Int4, name -> Text } }

let names: Vec<String> = pool
    .transaction(async |conn| {
        Ok::<_, Error>(rooms::table.select(rooms::name).load(conn).await?)
    })
    .await?;
```

There is no way to get a connection outside `transaction`, so there is no session state to forget
to reset. Outside a tenant scope, `transaction` fails with `Error::Tenancy` instead of running
against no tenant.

## 4. The tenant scope

In a web service, `TenancyLayer` (Axum, Tonic, any Tower service) or `TenancyMiddleware` (Actix
Web) sets the scope for each request. In a job or a command:

```rust
tenancy.run(hotel, async { pool.transaction(async |conn| { /* ... */ }).await }).await??;
```

## Database per tenant

`tenantry-diesel` doesn't offer it: it needs a pool per tenant under a global connection budget,
which [`tenantry-sqlx`](../../crates/tenantry-sqlx) implements. Use `TenantPools` for those tenants,
and run Diesel over its connections with diesel-async's `AsyncConnectionWrapper`.

See the [Databases and ORMs chapter](../../guide/src/databases.md) of the guide for more.
