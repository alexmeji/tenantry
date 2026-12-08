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

## Provisioning and migrations

Keep the tenants' migrations in a directory of their own, apart from the application's, and give
them to a `TenantProvisioner`:

```rust,ignore
laravel::db::migrations!(fn tenant_migrations = "database/tenant_migrations");

let tenancy = Tenancy::builder(store.clone())
    .spawner(tenantry_laravel::spawn)
    .listener_with({
        let connections = connections.clone();
        move |events| {
            TenantProvisioner::new(connections, events)
                .migrations(tenant_migrations())
                .drop_storage_on_delete() // optional: deleting a tenant drops its data
        }
    })
    .build();
```

When `tenancy.create(hotel)` returns `Ok`, the hotel's database (or schema, or file) exists and
its migrations have run, with the hotel's connection as the default, so `db::query!` in a
migration reaches the hotel. If any step fails, what was created is dropped and the tenant record
is removed: there are no half-created tenants. Storage that already exists is never adopted.

`spawner(tenantry_laravel::spawn)` is required: `create` runs the provisioning in a task of its
own, so it finishes even if the request that started it is cancelled, and that task needs the
Laravel application.

To run new tenant migrations on every tenant, register them with the provider, which adds a
`tenantry:migrate` command:

```rust,ignore
TenancyServiceProvider::new(layer, connections)
    .migrations(tenancy.clone(), tenant_migrations())
```

```shell
./app tenantry:migrate --force                    # every tenant, 4 at a time
./app tenantry:migrate acme globex --force        # only these
./app tenantry:migrate --concurrency 16 --continue-on-error --force
```

As with Laravel's `migrate`, it asks for `--force` in production (or when `APP_ENV` is unset).
Ids that aren't in the tenant store are refused, and storage that doesn't exist is never
migrated. A schema migrates with only itself on the `search_path`, even with
`extra_search_path(["public"])`, so its migrations and tables can't land in `public`.
On PostgreSQL and MySQL, each tenant migrates under a lock on the database server, so two
instances that deploy at once never run the same tenant's migrations twice. Application code can
do the same through the `TenantFleet` service.

The row-level strategy has nothing per tenant to create or migrate: its tables are shared, and
migrate with the application's own migrations.

## Outside a request

Jobs, commands and spawned tasks run tenant work with `TenantConnections::run`, which starts the
tenant scope and makes the tenant's connection the default:

```rust,ignore
connections.run(&tenancy, tenant, async { send_invoices().await }).await?;
```

Use it to switch tenants inside a tenant request too. A bare `Tenancy::run(other, ..)` there would
change the tenant but keep the outer tenant's default connection, so `other`'s code would read and
write the wrong database. With a `TenantProvisioner`, or `.listener(connections.guard())` on the
`Tenancy`, that is refused with an error.

## Sessions

Every tenant shares one session store and one `APP_KEY`. The tenancy middleware binds each
session to the tenant it started under: a session cookie from `acme` replayed on `globex`'s host is
emptied before the handler runs, so a user signed in at one tenant is a guest at another. Anything
else your application keeps outside the tenant's database (cache entries, files) needs a
per-tenant key of its own; see `tenantry::scoped`.

With a `TenantProvisioner`, deleting a tenant also closes its connection; without one, call
`connections.forget(&id)`.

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
- The migrator comes from `laravel-rust-database`, which `laravel-rust` doesn't re-export: a new
  `laravel-rust` release may need a new `tenantry-laravel` release.
