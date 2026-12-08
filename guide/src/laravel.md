# Laravel for Rust

`tenantry-laravel` brings tenantry to [Laravel for Rust](https://crates.io/crates/laravel-rust)
applications. Each tenant gets its own Laravel database connection, and inside that tenant's
requests it is the default connection: models, `db::query!` and everything else that uses the
default connection reach the tenant's data, with no change to application code.

It needs Rust 1.99, like `laravel-rust`.

```toml
[dependencies]
tenantry = "0.2"
tenantry-tower = "0.2"
tenantry-laravel = { version = "0.2", features = ["postgres"] }
```

## Installing it

Build the connections and the tenancy layer, then register the service provider:

```rust,ignore
use laravel::Application;
use tenantry::Tenancy;
use tenantry::resolve::http::SubdomainResolver;
use tenantry_laravel::{TenancyServiceProvider, TenantConnections};
use tenantry_tower::TenancyLayer;

let connections = TenantConnections::postgres_database(&tenants_url, "hotel_")?
    .global_max_connections(200)
    .per_tenant_max_connections(4)
    .build()?;
let tenancy = Tenancy::builder(store.clone()).build();
let layer = TenancyLayer::new(tenancy, SubdomainResolver::new(store, ["example.com"]));

Application::configure()
    .with_providers(|providers| {
        providers.add(TenancyServiceProvider::new(layer, connections));
    })
    .create();
```

The provider appends two middleware to the `web` group (`.group(Group::Api)` or `Group::Both`
for the others): `TenancyLayer`, which resolves and authorizes the tenant exactly as in any other
tenantry application, and `TenantConnectionLayer`, which runs the handler with the tenant's
connection as the default.

They run after the framework's own middleware, so sessions and CSRF use the application's
connection, and only the handler uses the tenant's.

## Strategies

| Constructor | Isolation | Feature |
|---|---|---|
| `TenantConnections::postgres_database(url, prefix)` | A database per tenant, `{prefix}{id}` | `postgres` |
| `TenantConnections::mysql_database(url, prefix)` | A database per tenant, `{prefix}{id}` | `mysql` |
| `TenantConnections::sqlite_files(dir, prefix)` | A file per tenant, `{dir}/{prefix}{id}.sqlite` | `sqlite` |
| `TenantConnections::postgres_schema(url, prefix)` | A schema per tenant, as the `search_path` | `postgres` |
| `TenantConnections::postgres_row_level(url)` | Shared tables, Row-Level Security on `tenantry.tenant_id` | `postgres` |

Each tenant's connection is set up through typed connect options (the database name, the file,
or a startup parameter), never through SQL text, and it is only ever used for that tenant, so
there is nothing to reset between requests.

With the row-level strategy, the provider refuses to boot if the database role is a superuser or
has `BYPASSRLS`: policies wouldn't apply to it. Write the policies with
`tenantry_postgres::rls::policy_sql`.

SQLite files that don't exist are not created unless you call `create_missing_files()`, so a
wrong tenant id fails instead of creating an empty database.

## The connection budget

Every tenant connection is a pool of up to `per_tenant_max_connections`. Registering one reserves
that many units of `global_max_connections`; when the budget is full, the least recently used
connection that no request is using is closed and unregistered. If every connection is in use, the
request waits up to the acquire timeout (5 seconds by default) and then gets a
`503 Service Unavailable`.

So at most `global_max_connections / per_tenant_max_connections` tenants have requests running at
once. Size those numbers for the tenants you serve concurrently, and keep
`global_max_connections` times the number of application instances under the database server's
connection limit.

## Outside a request

Jobs, commands and spawned tasks run tenant work with `Tenancy::run` and `TenantConnections::scope`:

```rust,ignore
tenancy
    .run(tenant, connections.scope(async { send_invoices().await }))
    .await??;
```

After deleting a tenant, `connections.forget(&id)` closes its connection right away.

## Framework stores

Inside a tenant request, the default connection is the tenant's. A database-backed cache store,
queue connection or feature store that names no connection uses it too: a job dispatched from a
tenant request would be written to the tenant's database, where no worker looks for it. The
provider logs a warning at boot for each default store in that situation. Give those stores the
application's connection by name (`DatabaseQueue::new().connection("central")`, and so on) unless
per-tenant storage is what you want.

Database sessions are not affected: the session middleware runs before the tenancy middleware, so
it reads and writes sessions with the application's connection.

## Limits

- The tenant connection is the default while the handler runs. A streaming response body that
  queries the database while it is sent runs after that, with the application's connection: query
  before you return the response.
- A connection handle kept past the request (in a static, or in a task started with
  `tokio::spawn`) keeps its pool open after the connection is evicted, outside the budget. Start
  such tasks with `TenantConnections::scope`.
- Provisioning (creating databases or schemas, running migrations for every tenant) is not part of
  this crate yet. `tenantry-sqlx` can do it against the same server.
