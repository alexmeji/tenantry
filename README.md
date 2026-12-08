# tenantry

[![crates.io](https://img.shields.io/crates/v/tenantry.svg)](https://crates.io/crates/tenantry)
[![docs.rs](https://img.shields.io/docsrs/tenantry)](https://docs.rs/tenantry)
[![CI](https://github.com/alexmeji/tenantry/actions/workflows/ci.yml/badge.svg)](https://github.com/alexmeji/tenantry/actions/workflows/ci.yml)
[![MSRV 1.94](https://img.shields.io/badge/MSRV-1.94-blue.svg)](https://github.com/alexmeji/tenantry#contributing)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)

Multi-tenancy for Rust services: framework-agnostic and secure by default. Each tenant gets its
own database, its own schema, or its own rows in shared tables (enforced by PostgreSQL Row-Level
Security), on PostgreSQL, MySQL or SQLite. The isolation holds for any code that uses the
connection: plain sqlx, SeaORM or raw SQL.

- **Fail-closed.** No resolved tenant means the operation fails. There is no "default" database
  to fall back to.
- **Isolation at the connection, not in the ORM.** A connection handed to tenant A *is* tenant
  A's: its database, its `search_path`, or its RLS setting. There is no plugin per ORM to keep in
  sync, and no query that slips past one.
- **No global state.** The tenant lives in an immutable, task-scoped context: it follows the
  request through `.await` points and `tenantry::spawn`, and nothing has to be reset afterwards.
- **Operable.** Per-tenant pools under a hard global connection budget, with LRU eviction; fleet
  migrations and fleet runs with bounded concurrency; background jobs that carry their tenant.
- **Testable.** `tenantry-test` checks *your* code for cross-tenant leaks against a real database.

> **Status: 0.2.** The API may change before 1.0. Requires Rust 1.94+ and Tokio.

## How a request is served

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant L as TenancyLayer
    participant S as Tenant store<br/>(CachedStore)
    participant T as Tenancy::run
    participant H as Your handler
    participant P as Tenant pools
    participant D as acme's data

    C->>L: GET /rooms (Host: acme.example.com)
    L->>S: resolve "acme"
    alt unknown, malformed or not authorized
        L-->>C: 404 Not Found (the same for all three)
    end
    L->>T: run as acme
    Note over T: bootstrappers, Initializing / Initialized events,<br/>task-scoped tenant context
    T->>H: call the handler
    H->>P: TenantDb::current()
    P->>D: a connection bound to acme<br/>(its database, search_path or RLS setting)
    D-->>H: rows of acme only
    H-->>C: 200 OK
    Note over T: Ending / Ended: nothing to reset,<br/>the context ends with the task
```

Outside a request (a job, a CLI command, a fleet migration) the same scope comes from
`Tenancy::run`; without a tenant scope, `TenantDb::current()` fails instead of guessing.

## Quickstart

Hotels as tenants, one database each, served by Axum. With PostgreSQL running
(`docker compose up -d --wait` in this repository), this is
[`examples/quickstart.rs`](examples/quickstart.rs):

```toml
[dependencies]
tenantry = "0.2"
tenantry-sqlx = "0.2"
tenantry-tower = "0.2"
tenantry-axum = "0.2"
axum = "0.8"
serde = { version = "1", features = ["derive"] }
sqlx = { version = "0.9", features = ["runtime-tokio", "postgres", "migrate", "macros"] }
tokio = { version = "1", features = ["full"] }
```

```rust
use axum::Router;
use axum::routing::get;
use serde::{Deserialize, Serialize};
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{BoxError, Tenancy, Tenant, TenantId, TenantStore as _};
use tenantry_axum::{CurrentTenant, Db};
use tenantry_sqlx::{
    PgTenantStore, Provisioner, SqlxBootstrapper, TenantPools, TenantWithDatabase,
};
use tenantry_tower::TenancyLayer;

// 1. Your tenant: any struct with an id.
#[derive(Clone, Serialize, Deserialize)]
struct Hotel {
    id: TenantId,
    name: String,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

impl TenantWithDatabase for Hotel {} // one database per hotel

// 2. Your handlers: the tenant and its database come from the request.
async fn rooms(hotel: CurrentTenant<Hotel>, Db(db): Db) -> Result<String, String> {
    let mut conn = db.acquire().await.map_err(|e| e.to_string())?; // this hotel's database only
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(&mut *conn)
        .await
        .map_err(|e| e.to_string())?;
    Ok(format!("{} has {count} rooms\n", hotel.name))
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let url = "postgres://postgres:postgres@localhost:55432/postgres";

    // 3. Where tenants are stored, and how their databases are managed.
    let store = PgTenantStore::<Hotel>::new(sqlx::PgPool::connect(url).await?);
    store.setup().await?;
    let pools = TenantPools::builder()
        .admin_url(url)
        .database_prefix("quickstart_")
        .build()?;

    // 4. Tenancy: open the tenant's database per request, create and migrate it per new tenant.
    let tenancy = Tenancy::builder(store.clone())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools.clone()))
        .listener_with(|events| {
            Provisioner::new(pools, events).migrator(sqlx::migrate!("./migrations"))
        })
        .build();

    if tenancy.store().find(&"acme".parse()?).await?.is_none() {
        tenancy
            .create(Hotel {
                id: "acme".parse()?,
                name: "Acme Resort".into(),
            })
            .await?; // the database exists and is migrated when this returns
    }

    // 5. The app: `acme.localhost` is Acme's; unknown hosts get a 404.
    let app = Router::new()
        .route("/rooms", get(rooms))
        .layer(TenancyLayer::new(
            tenancy.clone(),
            SubdomainResolver::new(store, ["localhost"]),
        ));

    let listener = tokio::net::TcpListener::bind("127.0.0.1:3000").await?;
    println!("try: curl -H 'Host: acme.localhost' localhost:3000/rooms");
    axum::serve(listener, app).await?;
    Ok(())
}
```

```console
$ curl -H 'Host: acme.localhost' localhost:3000/rooms
Acme Resort has 0 rooms
$ curl -i -H 'Host: initech.localhost' localhost:3000/rooms
HTTP/1.1 404 Not Found
```

Creating a tenant created and migrated `quickstart_acme`. A request for Acme can only ever get
connections to that database, and code without a tenant gets an error, not a connection.

## Choosing an isolation strategy

The application code is the same for all three; the choice is one line at startup.

```mermaid
flowchart LR
    R([request for acme]) --> C{strategy}
    C -->|database per tenant| P1[acme's pool] --> D1[(database hotel_acme)]
    C -->|schema per tenant| P2[shared pool<br/>search_path = hotel_acme] --> D2[(shared database<br/>schema hotel_acme)]
    C -->|row-level| P3[shared pool<br/>tenantry.tenant_id = acme] --> D3[(shared tables<br/>RLS keeps acme's rows)]
```

| Strategy | Type | A tenant's data lives in | Kept apart by |
|---|---|---|---|
| Database per tenant | `TenantPools` | its own database | separate pools, under a global connection budget |
| Schema per tenant | `SchemaPerTenant` | its own schema in a shared database | `search_path`, set on every connection |
| Row-level | `RowLevel` | shared tables, with a tenant column | PostgreSQL Row-Level Security policies |

Row-level mode refuses to start with a role that bypasses RLS, and `rls::audit` lists tenant
tables without a policy. Behind PgBouncer in transaction mode, use `transaction_pooler()`: only
transactions are allowed, with a setting local to each one.

For production:

```mermaid
flowchart TB
    subgraph Budget["global_max_connections = 100"]
        A["acme pool (5)<br/>in use"]
        G["globex pool (5)<br/>in use"]
        I["initech pool (5)<br/>idle, least recently used"]
        F["free units"]
    end
    N([request for umbrella]) --> Q{room in the budget?}
    Q -->|yes| F
    Q -->|no| E{an idle pool?}
    E -->|yes| X["close initech's pool,<br/>open umbrella's"]
    E -->|no, all in use| W["wait up to acquire_timeout,<br/>then Exhausted (503)"]
```

- **Database per tenant** leases a tenant's pool for the whole request by default, so
  `global_max_connections / per_tenant_max_connections` tenants (20 by default) can have requests
  in flight. `lease_per_connection()` leases per query instead. See the `TenantPools` docs.
- **Shared pools** (schema per tenant, row-level) serve every tenant from one pool;
  `max_connections_per_tenant(n)` stops one busy tenant from taking all of it.
- **`CachedStore`** keeps resolved tenants for a TTL, so a request doesn't query the tenant
  store every time.
- **`PgTenantStore`** doesn't reuse a deleted tenant's id, so a new row-level tenant can't inherit
  old rows.
- **Tokens:** `BearerTokenResolver` takes any `TokenVerifier`; the `jwt-jsonwebtoken` feature
  adds a ready-made `JwtVerifier`.

### Engines

PostgreSQL is the default. MySQL and SQLite are behind the `mysql` and `sqlite` features of
`tenantry-sqlx`, with the same names in `tenantry_sqlx::mysql` and `tenantry_sqlx::sqlite`.

| | PostgreSQL | MySQL | SQLite |
|---|---|---|---|
| Database per tenant | yes | yes | yes: a file per tenant |
| Schema per tenant | yes (`search_path`) | yes (`USE`, a database per tenant on one shared pool) | — |
| Row-level | yes (Row-Level Security) | — | — |

Row-level isolation is PostgreSQL only: MySQL and SQLite can't enforce it in the database, and a
filter that every query has to remember isn't isolation. On MySQL, connections that serve no
tenant sit on an empty `tenantry_no_tenant` database, so an unqualified table name fails.

- **MySQL schema per tenant** closes connections that set user variables, which MySQL can't
  clear. The pool's user needs `GRANT SELECT ON performance_schema.user_variables_by_thread`.
- **SQLite:** a tenant's SQL could `ATTACH` another tenant's file. Build SQLite without it
  (`LIBSQLITE3_FLAGS="-DSQLITE_MAX_ATTACHED=0"`) and call `require_attach_disabled()`, which
  refuses to start on a build that still has it.
[`examples/engines.rs`](examples/engines.rs) runs one axum app on MySQL and SQLite.

## Using an ORM

Hand the ORM the pool from `TenantDb::current()?.pool()`. Every connection it takes from that pool
is bound to the current tenant, and an entity needs no tenant column or filter. See
[`examples/seaorm.rs`](examples/seaorm.rs), which runs unchanged on all three strategies.

For Diesel, [`tenantry-diesel`](crates/tenantry-diesel) gives a pool whose `transaction` runs as
the current tenant (schema per tenant or row-level, on PostgreSQL). Step by step:
[`examples/diesel`](examples/diesel/README.md).

For [Laravel for Rust](https://crates.io/crates/laravel-rust),
[`tenantry-laravel`](crates/tenantry-laravel) gives each tenant its own Laravel connection and makes
it the default for that tenant's requests, so models and queries need no change. New tenants get
their database created and migrated with Laravel migrations, and `tenantry:migrate` brings every
tenant up to date. Step by step: [`examples/laravel`](examples/laravel/README.md).

## Fleets and jobs

```rust
// Migrate every tenant, eight at a time.
let report = tenancy.for_each_tenant().concurrency(8).migrate(pools, &MIGRATOR).await?;

// Run code as every tenant.
let report = tenancy.for_each_tenant().run(|ctx| async move { /* … */ Ok(()) }).await;

// Background jobs: the tenant id travels with the job, and the worker runs it in a fresh scope.
let envelope = TenantEnvelope::capture(SendInvoice { booking: 42 })?; // in a request
tenancy.run_job(envelope, send_invoice).await?;                       // in the worker
```

See [`examples/fleet.rs`](examples/fleet.rs) and [`examples/jobs.rs`](examples/jobs.rs).

## Testing for leaks

```rust
#[tokio::test]
async fn rooms_are_isolated() {
    let harness = IsolationHarness::builder(isolation).migrator(&MIGRATOR).build().await.unwrap();

    harness.assert_isolated(|_| add_room("101"), |_| count_rooms()).await; // A writes, B and C can't see it
    harness.assert_fails_without_tenant(count_rooms).await;               // no tenant, no data
    harness.assert_no_crosstalk(100, |_| async { count_rooms().await.map(drop) }).await;

    harness.cleanup().await.unwrap();
}
```

See [`examples/isolation_tests.rs`](examples/isolation_tests.rs).

## Security

Tenant isolation fails silently: a query that lost its tenant returns rows, just the wrong ones.
So tenantry doesn't rely on application code remembering a filter. Each guarantee below is
enforced by the library or the database, checked at startup where it can be, and covered by a
test that fails without it.

### What tenantry guarantees

**Without a tenant, nothing**

- Code outside a tenant scope gets `NoTenant`, never a default database, schema or tenant.
- Connections that serve no tenant are parked where no tenant's data is: a `search_path` naming
  a schema that never exists (PostgreSQL), an empty `tenantry_no_tenant` database (MySQL), an
  empty RLS setting.
- The context is task-scoped: two concurrent requests can't see each other's tenant, and
  nothing has to be reset afterwards. It doesn't follow `tokio::spawn` silently; use
  `tenantry::spawn`.

**Requests**

- A resolver that lets the client pick the tenant (a header or a path) refuses to start without
  an `Authorizer`. Opting out takes an explicit `allow_untrusted_resolution()`.
- An unknown tenant and a forbidden one get the same `404`, so tenants can't be enumerated.
  Error details go to `tracing`, never into responses.
- Ambiguous hosts are rejected: duplicate `Host` headers, or a `Host` that disagrees with the
  request's authority. `X-Forwarded-Host` is read only when you trust a proxy explicitly.
- `JwtVerifier` checks the signature with the algorithms you list (no algorithm switching), the
  expiry, and the issuer and audience you set. It never prints its key.

**Connections**

- *Database per tenant:* every new connection checks it opened the tenant's database.
- *Schema per tenant and row-level:* a shared connection is reset when it comes back to the pool
  (tenant setting cleared, temporary tables and advisory locks dropped). A connection that can't
  be reset, such as one left inside a transaction or, on MySQL, one with user variables, is
  closed instead of reused.
- *Row-level:* the pool refuses a role that bypasses Row-Level Security, policies are created
  with `FORCE ROW LEVEL SECURITY`, and `rls::audit` lists tenant tables without a policy.
- *SQLite:* a build that still allows `ATTACH` is refused by `require_attach_disabled()`.
- *Diesel:* the tenant is set per transaction (`set_config(..., true)`), so it can't outlive it.

**Tenants and shared stores**

- A deleted tenant's id is retired, so a new row-level tenant can't inherit old rows (0.1.0 had
  a race here; fixed in 0.2.0). Reusing an id is an explicit `release_id` or `allow_id_reuse()`.
- Cache keys, object keys and paths from `tenantry::scoped` are built from the tenant id, which
  can't contain `:` or `/`. Relative keys and paths with `..`, empty segments or absolute paths
  are refused.
- One tenant can't take every connection: a global budget for per-tenant pools, and
  `max_connections_per_tenant` for shared pools, fail with `Exhausted` or `TenantBusy` instead
  of queueing forever.

### What stays your responsibility

- **The authorizer's logic.** tenantry makes sure one runs; it can't know who may act as whom.
- **Superuser and admin connections.** Migrations, the central database and any pool you open
  yourself are outside tenantry's isolation.
- **Data keyed by tenant outside the database**, unless it goes through `tenantry::scoped`:
  logs, analytics, files you name by hand.
- **Symbolic links** inside a tenant's directory: `TenantDir` can't see them.
- **How fast a change reaches every server.** `CachedStore` keeps a tenant for its TTL. An
  update or a deletion is seen at once by the process that made it; other processes see it when
  their entry expires, unless they hear about it sooner. On PostgreSQL, install
  `tenantry_sqlx::invalidation` and run `listen` in every process to propagate changes within
  milliseconds. On MySQL and SQLite there is no such channel: for changes that must take effect
  everywhere at once (suspending a tenant, downgrading a plan), use a short TTL or call
  `CachedStore::invalidate` from your own messaging.

### How it is checked

- Every fix comes with a test that fails without it, and that is verified by reverting the fix.
- `tenantry-test` runs the same checks against *your* code: writes stay with their tenant, no
  tenant means no data, and concurrent tenants don't see each other.
- The parsers that read client input (tenant ids, hosts, resolvers, JWT claims, scoped keys) are
  fuzzed weekly, with assertions on their properties, not only on crashes.
- The PostgreSQL and MySQL integration tests run weekly in CI and before every release; every
  change runs the unit and SQLite tests, `cargo-deny`, and the minimum supported Rust version.

To report a vulnerability, see [`SECURITY.md`](SECURITY.md).

## Crates

| Crate | What it does |
|---|---|
| [`tenantry`](crates/tenantry) | The core: tenants, resolvers, the task-scoped context, lifecycle events, fleet runs, job envelopes. No database or framework dependency. |
| [`tenantry-postgres`](crates/tenantry-postgres) | Driver-free PostgreSQL rules: names, isolation SQL, RLS policies and audit. |
| [`tenantry-sqlx`](crates/tenantry-sqlx) | The three strategies on sqlx, for PostgreSQL, MySQL and SQLite: pools, `TenantDb`, provisioning, migrations, a tenant store. |
| [`tenantry-tower`](crates/tenantry-tower) | `TenancyLayer`: resolves the tenant per request, for Axum, Tonic and any Tower service. |
| [`tenantry-axum`](crates/tenantry-axum) | The `CurrentTenant<T>` and `Db` extractors. |
| [`tenantry-diesel`](crates/tenantry-diesel) | Diesel (diesel-async) on PostgreSQL: schema-per-tenant and row-level pools whose tenant setting is local to each transaction. |
| [`tenantry-actix`](crates/tenantry-actix) | `TenancyMiddleware` and the `CurrentTenant<T>` and `Db` extractors for Actix Web. Same rules as the Tower layer. |
| [`tenantry-laravel`](crates/tenantry-laravel) | [Laravel for Rust](https://crates.io/crates/laravel-rust): a database connection per tenant (database, file, schema or RLS), made the default connection for that tenant's requests, under a global connection budget; provisioning with Laravel migrations and a `tenantry:migrate` command. Needs Rust 1.99. |
| [`tenantry-test`](crates/tenantry-test) | The isolation test harness. |

A step-by-step guide is in [`guide/`](guide/src/SUMMARY.md) (`mdbook serve guide` to read it
locally). How it works and why: [`docs/design.md`](docs/design.md), and the build journal in
[`docs/journal`](docs/journal).

## Contributing

Contributions are welcome: bug reports, documentation, tests and code. For anything larger than
a small fix, open an issue first so we can agree on the approach.

### Setup

You need Rust 1.94 or newer and Docker.

```sh
git clone https://github.com/alexmeji/tenantry
cd tenantry
docker compose up -d --wait   # PostgreSQL 17 on :55432, MySQL 8.4 on :53306
```

### Running the tests

CI runs the unit tests, the SQLite tests, lints and docs. **The PostgreSQL and MySQL
integration tests run locally**: without a database URL they skip themselves, so run them with
the databases up before opening a pull request.

```sh
export TENANTRY_TEST_DATABASE_URL=postgres://postgres:postgres@localhost:55432/postgres
export TENANTRY_TEST_MYSQL_URL=mysql://root:mysql@localhost:53306/mysql
export TENANTRY_REQUIRE_DB=1   # a missing database fails instead of skipping

cargo test --workspace --all-features
```

Before a pull request, these must pass too (CI checks them):

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --all-features
cargo +1.94 test --workspace --all-features          # the minimum supported Rust version
cargo clippy -p tenantry-sqlx --no-default-features --features sqlite --all-targets -- -D warnings
cargo deny check                                      # advisories, licenses, sources
```

The examples double as end-to-end checks. Most need the databases:

```sh
cargo run -p tenantry-examples --bin isolation_tests
cargo run -p tenantry-examples --bin engines -- mysql-schema
```

A [scheduled workflow](.github/workflows/scheduled.yml) runs the database tests, coverage and
fuzzing weekly. To run them yourself:

```sh
cargo llvm-cov --workspace --all-features --exclude tenantry-examples   # line coverage
cargo bench -p tenantry                                                  # criterion benchmarks
cd fuzz && cargo +nightly fuzz run host                                  # also tenant_id, resolvers, jwt_claims, scoped
```

The fuzz targets check properties, not only crashes: an accepted `TenantId` matches its
grammar, a normalized host has no port or empty label, and a resolver only returns tenants that
exist. A crash found by fuzzing becomes a regular test with the fix.

### Guidelines

- **Every fix comes with a test that fails without it.** Isolation bugs pass silently, so a test
  that can't fail proves nothing. Run the test against the code without your fix and check that
  it fails.
- **Isolation is enforced below application code.** Features that rely on every query
  remembering a filter won't be merged as isolation.
- Public items need doc comments, `unsafe` is forbidden, and clippy runs with `-D warnings`.
- Small, focused commits with messages that explain *why*. Add a line to the
  [changelog](CHANGELOG.md) for user-visible changes.
- Code, docs and commit messages are in English.

The design and its reasons are in [`docs/design.md`](docs/design.md); the build journal in
[`docs/journal`](docs/journal) explains how past decisions were made.

### Releasing

Releases are cut with [release-plz](https://release-plz.dev), and only by maintainers. The
workflow is off until the repository variable `RELEASE_PLZ` is set to `enabled` and the
`CARGO_REGISTRY_TOKEN` secret holds a crates.io token. Then every push to `main` opens or updates
a release pull request with the version bumps, checked with `cargo-semver-checks` against the
published crates. Merging that pull request publishes the crates and tags the release. Update
[`CHANGELOG.md`](CHANGELOG.md) in the release pull request.

### Reporting a vulnerability

Please don't open a public issue for a security problem. See [`SECURITY.md`](SECURITY.md).

### Code of conduct

This project follows the [Rust Code of Conduct](CODE_OF_CONDUCT.md).

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any
additional terms or conditions.
