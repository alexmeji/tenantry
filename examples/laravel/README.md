# tenantry with Laravel for Rust

A step-by-step guide to a multi-tenant [Laravel for Rust](https://crates.io/crates/laravel-rust)
application: hotels as tenants, each with its own database. Your handlers and models stay plain
Laravel: [`tenantry-laravel`](../../crates/tenantry-laravel) makes the hotel's connection the
default one for each of its requests.

A runnable version of this guide is
[`crates/tenantry-laravel/examples/hotels.rs`](../../crates/tenantry-laravel/examples/hotels.rs):

```sh
cargo run -p tenantry-laravel --example hotels --features sqlite
curl -H 'Host: acme.localhost'   http://127.0.0.1:3000/api/rooms
curl -H 'Host: globex.localhost' http://127.0.0.1:3000/api/rooms
```

## How it fits in

```mermaid
flowchart TB
    C([GET /api/rooms<br/>Host: acme.example.com]) --> FW
    subgraph FW["Laravel middleware"]
        direction TB
        G[global: trusted hosts, CORS, ...] --> W["web group: cookies, StartSession, CSRF"]
    end
    W --> TL["TenancyLayer<br/>resolve + authorize acme, or 404"]
    TL --> CL["TenantConnectionLayer<br/>default connection = tenantry:acme"]
    CL --> H["your handler<br/>models, db::query!"]
    H --> DA[(acme's database)]
    W -. sessions .-> DC[(application database)]
```

The tenancy middleware runs after the framework's own, so sessions and CSRF use your application's
connection, and only the handler uses the hotel's.

## 1. Dependencies

Laravel for Rust needs Rust 1.99.

```toml
[dependencies]
laravel-rust = { version = "0.2", default-features = false, features = ["database"] }
tenantry = "0.2"
tenantry-tower = "0.2"
tenantry-laravel = { version = "0.2", features = ["postgres"] } # or "mysql", "sqlite"
```

## 2. Your tenant

Any struct with a `TenantId`. Store it where you like: `tenantry-sqlx` has tenant stores for
PostgreSQL, MySQL and SQLite, and `InMemoryStore` is enough to start.

```rust
use tenantry::{Tenant, TenantId};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
struct Hotel {
    id: TenantId,
    name: String,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}
```

## 3. Pick a strategy

```rust
use tenantry_laravel::TenantConnections;

// A database per hotel: hotel_acme, hotel_globex, ...
let connections = TenantConnections::postgres_database(&url, "hotel_")?
    .global_max_connections(200)    // all hotels together, per application instance
    .per_tenant_max_connections(4)  // one hotel's pool
    .build()?;
```

| Constructor | Each hotel's data lives in |
|---|---|
| `postgres_database(url, prefix)` / `mysql_database(url, prefix)` | its own database, `{prefix}{id}` |
| `sqlite_files(dir, prefix)` | its own file, `{dir}/{prefix}{id}.sqlite` |
| `postgres_schema(url, prefix)` | its own schema, as the `search_path` |
| `postgres_row_level(url)` | shared tables, filtered by Row-Level Security on `tenantry.tenant_id` |

When the budget is full, the least recently used idle hotel connection is closed; when every one
is busy, the request gets a `503` after the acquire timeout instead of overloading the database.

## 4. Register the provider

```rust
use laravel::Application;
use tenantry::Tenancy;
use tenantry::resolve::http::SubdomainResolver;
use tenantry_laravel::TenancyServiceProvider;
use tenantry_tower::TenancyLayer;

let tenancy = Tenancy::builder(store.clone()).build();
let layer = TenancyLayer::new(tenancy, SubdomainResolver::new(store, ["example.com"]));

Application::configure()
    .with_providers(|providers| {
        providers.add(TenancyServiceProvider::new(layer, connections));
        // .group(Group::Api) or Group::Both for the api routes
    })
    .create();
```

Unknown hotels, and hotels the request isn't allowed to act as, get the same `404`. Resolving the
hotel from a header or a path needs an authorizer: see
[Resolving the tenant](../../guide/src/resolving.md).

## 5. Write plain Laravel

```rust
async fn rooms() -> laravel::Result<Json<Vec<Room>>> {
    Ok(Json(db::query!("SELECT number, kind FROM rooms").select_as::<Room>().await?))
}
```

No tenant id, no filter: the default connection is the hotel's.

## 6. Provision new hotels

Keep the hotels' migrations in their own directory, and let a `TenantProvisioner` create and
migrate each new hotel's database:

```mermaid
sequenceDiagram
    participant App as Your code
    participant T as Tenancy
    participant P as TenantProvisioner
    participant DB as Database server
    App->>T: create(hotel)
    T->>T: store the hotel
    T->>P: Created
    P->>DB: CREATE DATABASE hotel_acme
    P->>DB: take the migration lock
    P->>DB: run the tenant migrations
    P->>DB: release the lock
    P-->>T: Ok
    T-->>App: Ok: the database exists and is migrated
    Note over P,DB: If a step fails, the database is dropped,<br/>the hotel is removed, and create returns the error.
```

```rust
laravel::db::migrations!(fn tenant_migrations = "database/tenant_migrations");

let tenancy = Tenancy::builder(store.clone())
    .spawner(tenantry_laravel::spawn) // provisioning runs in its own task: keep Laravel in it
    .listener_with({
        let connections = connections.clone();
        move |events| TenantProvisioner::new(connections, events).migrations(tenant_migrations())
    })
    .build();

tenancy.create(Hotel { id: "acme".parse()?, name: "Acme".into() }).await?;
// hotel_acme exists and is migrated; if anything failed, nothing is left behind.
```

Add `.migrations(tenancy.clone(), tenant_migrations())` to the provider to get a
`tenantry:migrate` command, which brings every hotel up to date after a deploy:

```shell
./app tenantry:migrate --force
```

## 7. Jobs and commands

Outside a request, enter the hotel's scope yourself:

```rust
tenancy
    .run(hotel, connections.scope(async { send_invoices().await }))
    .await??;
```

The runnable [`hotels`](../../crates/tenantry-laravel/examples/hotels.rs) example does all of
this with SQLite.

## Before production

- Give database-backed queue, cache and feature stores the application's connection by name.
  Inside a hotel's request the default connection is the hotel's, so a job dispatched there would
  land in the hotel's database. The provider warns about this at boot.
- With `postgres_row_level`, connect as a role without `BYPASSRLS`: the provider refuses to boot
  otherwise. Write the policies with `tenantry_postgres::rls::policy_sql`.
- Size `global_max_connections` × instances under the database's `max_connections`.
- Read the [Laravel for Rust chapter](../../guide/src/laravel.md) of the guide for the limits.
