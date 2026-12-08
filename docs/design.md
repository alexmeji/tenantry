# tenantry — Design Document (Phase 0)

> Status: **draft, pending approval**. Nothing described here is implemented yet.
> Date: 2026-12-07

---

## 0. One-page summary

- **Name:** `tenantry` is **available** on crates.io, as are `tenantry-sqlx`, `tenantry-tower`,
  `tenantry-axum` and `tenantry-test` (checked 2026-12-07 against the crates.io API). `tenantly`
  is also available as a fallback. Recommendation: **publish `0.0.0` placeholders for all five
  crates as soon as this design is approved**, to reserve the names.
- **Thesis:** rustango has the best pool layer of the existing options, but it is tied to its
  framework and does not carry the tenant into spawned tasks or jobs. The only framework-independent
  competitor (`tenancy` 0.1.0) has a sound model, but it falls short where
  production matters:
  - There is no global connection limit and no pool eviction.
  - The context is lost across `tokio::spawn`.
  - Database access is **not fail-closed**: a tenant without a `database` silently falls back to
    the central pool.

  `tenantry` wins by being **the safe, operable choice**: fail-closed by construction, a pool with
  a provable global connection budget (designed with managed Postgres such as RDS in mind),
  Tower-first, and a published isolation test harness.
- **No global state:** in frameworks with process-wide state, "initializing tenancy" **mutates
  global state** (the default connection, the cache prefix), so it has to be reverted, and a
  worker that forgets runs the next job as the wrong tenant. In `tenantry` the context is
  **immutable and scoped to a Tokio task**: when the scope ends, the state is gone. That
  cross-job leak is **structurally impossible**.
- **Proposed MSRV:** Rust **1.94** (required by sqlx 0.9; edition 2024 alone would need 1.85).

## Changes since approval

Small adjustments made while implementing, recorded so this document stays accurate:

- **M1:** `create` returns `()` (it used to return a `TenantContext`); `delete` takes no options
  (dropping a database belongs to `tenantry-sqlx`); bootstrappers and listeners return `BoxError`
  instead of dedicated error types; `Bootstrapper::bootstrap` reads the tenant from the
  `ContextBuilder` instead of a separate parameter; `Created` carries the tenant and is a blocking
  event; `EndReason::Failed` was dropped (`run` can't know whether a generic output is a failure).
- **M2:**
  - Every `Resolution::Found` carries the `Trust` of the source that matched (`Resolved { tenant,
    trust }`), and `TenantResolver::trust()` reports the lowest trust a resolver can produce. In an
    `.or()` chain, the authorizer requirement is decided by the lowest link.
  - The authorizer is required for untrusted resolvers in every build, not only `release`. The
    opt-out is explicit: `.allow_untrusted_resolution()`.
  - `JwtClaimResolver` became `BearerTokenResolver` with a user-implemented `TokenVerifier`. It
    covers JWTs and opaque tokens alike, and keeps a crypto library out of the core.
  - Deferred to a later milestone: the ready-made `jsonwebtoken` verifier and the `.cached(ttl)`
    resolver combinator.
  - `CentralOnlyLayer` takes an explicit list of central hosts.
  - Tenancy ends (the `Ended` event) when the response headers are ready. A streaming body keeps
    the context alive and in scope until it finishes.
- **M3:**
  - **Scope change: all three isolation strategies are in v0.1, on PostgreSQL.** The
    original plan shipped database-per-tenant only. M3 adds schema-per-tenant (`SchemaPerTenant`,
    selected through `search_path`) and single-database tenancy with a tenant column
    (`RowLevel`), chosen through one `Isolation` enum. Single-database isolation is enforced by
    PostgreSQL Row-Level Security rather than by query scoping in application code (see §7.4).
  - `IsolationStrategy` (a public trait, §7.4 of the approved design) became a closed `Isolation`
    enum. Three strategies don't need an extension point yet, and an enum keeps the per-acquire
    setup in one audited place.
  - `TenantDb` does not implement `sqlx::Executor`. It hands out connections (`acquire`) and
    transactions (`begin`) that deref to `PgConnection`, so `&mut *conn` is the executor. The
    shared-database modes must configure each connection before use, and that can't be done
    behind a borrowed executor without owning the connection.
  - `CentralDb` is not a type: the central database is a plain `PgPool`, and `TenantDb` can only
    come from a tenant scope or `Isolation::tenant_db`, so there's nothing to confuse it with.
  - `TenantPools::verify(replicas)` returns an error when the budget doesn't fit; it doesn't warn.
  - The core gained `TenancyBuilder::listener_with`, which hands a listener an `Events` handle,
    so integrations can dispatch `DatabaseCreated` and `Migrated` themselves. It also gained an
    optional `serde` feature for `TenantId`, where deserializing validates.
  - Provisioning is a `Provisioner` listener (create, migrate, and remove on failure), not a
    `provision().then(migrate)` builder. Seeding is left to the application's own listener.
- **M4:**
  - New crate `tenantry-postgres`, which holds the driver-independent part of `tenantry-sqlx`: name
    validation and quoting, the SQL of each strategy, RLS policy generation and the audit query.
    `InvalidDatabaseName` became `InvalidName`, and `rls::policy_sql` returns `InvalidName`.
  - Shared pools are tenant-aware: their hooks apply the tenant of the acquiring task (§7.4).
    `TenantDb::pool()` hands out a pool for libraries and ORMs. SeaORM works with no
    integration code, shown by `examples/seaorm.rs`.
  - The `sqlite` and `metrics` features of `tenantry-sqlx` are dropped for v0.1. SQLite isn't
    needed for tests now that CI runs PostgreSQL.
  - Fleet runs have two modes:
    - `run(|ctx| …)` initializes tenancy for each tenant, like a request;
    - `each(|tenant| …)` doesn't. Migrations use `each`, so a maintenance-mode listener that
      vetoes `Initializing` can't block the migration that ends maintenance.

    Each tenant runs in its own task, so a panic fails that tenant, not the run. Runs are
    fail-fast by default: after a failure no new tenant starts, and the rest are reported as
    skipped.
  - Fleet migrations are the `MigrateFleet` extension trait in `tenantry-sqlx`
    (`for_each_tenant().migrate(isolation, migrator)`), since the core knows no driver. It
    dispatches `Migrated` per tenant, and refuses row-level mode, where the schema is shared.
  - `TenantEnvelope` derives `serde` behind the core `serde` feature. `run_job` calls the job
    closure inside the scope, not only its future.
  - `tenantry-axum` has `CurrentTenant<T>` and `Db`. Optional tenants use axum 0.8's native
    `Option<CurrentTenant<T>>` instead of a separate `OptionalTenant<T>`. The database extractor
    is a wrapper, `Db(TenantDb)`, because Rust's orphan rule forbids implementing axum's trait
    for `tenantry-sqlx`'s type in a third crate.
  - Reporting which migrations a run applied is best effort when two processes migrate the
    same tenant at once: both may report the same versions. The database state is still correct,
    because sqlx's advisory lock serializes them (tested).
- **M5:**
  - `IsolationHarness` takes an `Isolation`, so it covers all three strategies; there is no
    SQLite mode, since CI runs PostgreSQL. Assertions panic like `assert!`, with a message that
    names the leaking tenants.
  - `assert_isolated` also fails when the writer can't see its own write: a `read` that ignores
    the write would otherwise pass vacuously.
  - `assert_no_crosstalk` also runs tasks *without* a tenant on the shared pool, as code that kept
    a pool beyond its scope would. A mutation test showed this case was otherwise untested: with
    `after_release` not clearing the tenant, every other check still passed.
  - `HttpIsolationAudit` (walking routes with another tenant's credentials) is deferred.
  - The README carries the quickstart; `examples/quickstart.rs` holds the same code, and CI
    compiles it.
- **After M5: MySQL and SQLite.**
  - `tenantry-sqlx` is generic over a sealed `Backend` trait (implemented for sqlx's `Postgres`,
    `MySql` and `Sqlite`). The pool cache, budget, `TenantDb`, shared pools, provisioning and fleet
    migrations are written once; the trait holds what differs: DDL, putting a connection in a
    tenant, and reading which database a connection is on. Its methods are hidden and may change
    in minor releases; it is sealed so they can.
  - Per-engine names are type aliases (`tenantry_sqlx::mysql::TenantDb` is
    `generic::TenantDb<MySql>`), as in sqlx (`PgPool` is `Pool<Postgres>`). Aliases, not default
    type parameters: a default doesn't take part in inference, so `TenantDb::current()` would not
    compile on a generic type. The crate root keeps the PostgreSQL aliases, so existing code is
    unchanged.
  - Tenant naming moved to the core (`tenantry::database`), since it no longer belongs to one
    engine.
  - MySQL schema per tenant selects a database with `USE`. MySQL can't scope `USE` to a
    transaction, so it is session-level and `after_release` resets it, to an empty
    `tenantry_no_tenant` database that `build()` creates and checks has no tables.
  - **MySQL prepared statements are bound to the database they were prepared in**, and sqlx
    caches them per connection. A cached `SELECT … FROM rooms` kept reading the previous tenant's
    table after `USE`. The shared pool now clears the statement cache on every switch. A test
    catches the leak, and so does the isolation harness on its own. PostgreSQL re-plans when the
    `search_path` changes, so it isn't affected.
  - SQLite has database per tenant only: files are opened with `create_if_missing(false)`, so an
    unprovisioned tenant fails to connect; creation uses `create_new`, so two concurrent creates
    can't both succeed. `verify()` returns `Unsupported`, as there is no server limit.
  - No row-level mode outside PostgreSQL: neither MySQL nor SQLite has row-level security, and a
    query filter isn't isolation the database enforces.
- **After M5: security and performance review.** An independent review, with each finding
  reproduced against real databases, led to these changes (journal 07):
  - Shared connections are cleaned on release, beyond the tenant setting (see the threat table).
  - `Tenancy::create` finishes in its own task once the tenant is stored, so a cancelled caller
    can't leave a stored tenant without its database.
  - A lease has one deadline for everything it waits on; evicted pools close in the background,
    keeping their budget until their connections are gone; waiters wake on lease release.
  - Hooks must not fail on a tenant-specific problem: sqlx retries a failing `after_connect` until
    the timeout. MySQL falls back to the empty database when the tenant's is missing.
  - Reserved names, a stricter `rls::audit`, canonical ids in RLS policies, credentials kept out
    of `Debug`, a drop guard for the draining mark, and two host-resolution edge cases.
  - Not changed at first, documented instead: a lease lasts for the whole `TenantDb` (hence the
    active tenant ceiling), no per-tenant cap on shared pools, MySQL user variables, SQLite
    `ATTACH`, and no lookup cache in resolvers. All five were then addressed (next entry).
- **After the review: the documented limits, closed (journal 08).**
  - `TenantPools::lease_per_connection()`: optional; the default keeps one lease per `TenantDb`.
  - `max_connections_per_tenant(n)` on shared pools, enforced in `TenantDb::acquire` and `begin`.
    Hooks can't enforce it: sqlx gives no way to tie a permit to a connection.
  - MySQL closes shared connections that set user variables, checked through `performance_schema`
    in the round trip that already resets the connection.
  - SQLite: `require_attach_disabled()` checks a build compiled without `ATTACH`. sqlx can't turn
    it off at run time without `unsafe`.
  - `CachedStore` instead of the planned `.cached(ttl)` resolver combinator: caching at the store
    serves every resolver, needs no `moka`, and invalidates on `Deleted`.
  - `PgTenantStore` retires deleted ids, so a new tenant can't inherit row-level data.
  - `JwtVerifier` (feature `jwt-jsonwebtoken`). The planned separate `jwt` feature was not needed:
    `BearerTokenResolver` and `TokenVerifier` are part of `http`.
- **After 0.1.0: frameworks, ORMs and Laravel for Rust (journal 09).**
  - `tenantry-actix`, `tenantry-diesel` and `tenantry::scoped`; the request rules shared by every
    web integration moved to `tenantry::resolve::gate`.
  - `tenantry-laravel`: a Laravel connection per tenant, made the default for its requests, under
    a global budget; provisioning with Laravel migrations, migrated under a server-side lock.
  - `TenancyBuilder::spawner`: integrations choose how `Tenancy` starts its own tasks, so a
    framework's task-local context reaches `Created` listeners and fleet work.
- **Second security review (journal 10).** Fixed: Laravel schemas migrating into `public`, a
  nested `Tenancy::run` keeping the outer tenant's Laravel connection (now refused; switch with
  `TenantConnections::run`), Laravel sessions shared across tenants, Diesel and sqlx session
  state surviving release, tenant enumeration through `must_match`, custom domains shadowing
  subdomains (`DomainResolver::reserve`), and lifecycle cleanup on panics and cancellation.

---

## 1. Research: what exists and what it lacks

I read the source each crate publishes on crates.io, not just its README.

### 1.1 `tenancy` 0.1.0 (abdasis/tenancy-rs, Nov 2026) — the real competitor

It has:

- a framework-free core, with `Tenancy` as an `Arc` handle;
- bootstrappers with `bootstrap`/`revert`, rolled back if one fails;
- 9 events;
- chainable resolvers over a framework-agnostic `RequestInfo`;
- the context in a `tokio::task_local!`;
- scoped ports (cache, storage, session) that fail with `NotResolved`;
- about 90 tests.

What it lacks:

| Area | Problem |
|---|---|
| Pools | `RwLock<HashMap<TenantId, PgPool>>` with no eviction (a code comment admits it), no global limit, and no *single-flight*: two concurrent cold requests each build a pool and the last one wins. |
| Fail-closed DB access | The tenant pool is fetched with `current_context()?.get::<TenantPool>()`, which returns an `Option`. **A tenant without `database` uses the central pool.** The HTTP edge fails closed; data access does not. |
| `spawn` | `Tenancy::spawn` re-runs the whole bootstrap lifecycle in the new task. There is no cheap way to carry the existing context over. |
| Cancellation | If the request is cancelled, the `revert`s don't run (only a `warn!` in `Drop`). |
| Integration | Only an Axum `from_fn` middleware; no Tower `Layer`. |
| Operations | `migrate_all` is sequential and stops at the first error, with no per-tenant report and no concurrency limit. |
| Types | `TenantId` is fixed to `i64`. The path prefix is fixed to `/t/{slug}`. No JWT resolver. |
| Quality | Postgres tests don't run in CI (no Postgres service is started). Docs are in Indonesian. |

### 1.2 `axum-tenancy` 0.1.0 (Jan 2024)

A placeholder: `src/lib.rs` is the `cargo new` template (`fn add`). It only reserves the name. Its
README talks about tying tenancy to `axum-login` with SQLite. Nothing to learn from it, other than
that the name is taken.

### 1.3 `laravel-tenanted` 0.4.2 (for laravel-rust)

Fully coupled to the laravel-rust framework (its DatabaseManager, DI, context and Artisan) and
inspired by Rails' ActiveRecord::Tenanted. Postgres is second-class: it does not provision with
`CREATE DATABASE`. It does, however, have **the best security ideas of the group**, and we will
adopt them:

- **Trust classification of resolvers** (`UntrustedHttp` vs `SignedSession`). If the tenant comes
  from client input (header, path), an *authorizer* or an explicit opt-in
  (`allow_public_tenants()`) is required, and in production the app refuses to start without an
  authorizer. A denial returns **the same 404 as a missing tenant**, so tenants can't be
  enumerated.
- **Paranoid Host parsing.** It rejects duplicate Host headers, a Host that disagrees with the
  URI authority, Host vs `X-Forwarded-Host` conflicts, comma-separated XFH, and multi-label
  subdomains.
- **Sentinel connection.** The default connection is `NO_TENANT_CONNECTION`, so any query outside a
  tenant scope fails.
- **Pinning pools that are in use.** An RAII guard prevents evicting or deleting a pool with
  in-flight work, and `delete` drains with a timeout.
- **Jobs never resurrect a deleted tenant.** If a job's tenant no longer exists, the job fails
  permanently.
- **Epoch-based cache keys.** The cache prefix includes an epoch, so a reused slug cannot see the
  previous tenant's cache.
- **`TenantIsolationAudit`.** It walks routes with a `{tenant}` parameter, probes them as a victim
  tenant and checks they are rejected. This is the direct inspiration for our harness.

What it lacks:

- It is locked to one framework.
- The LRU limit is *soft*: if every pool is busy, the cache grows without bound.
- There is no global connection limit, and the LRU is O(n).
- Resolvers are a single closure rather than composable traits.
- IDs are untyped `String`s.
- Migrations are sequential, with no lock across replicas.
- There is no bootstrapper trait.
- Event errors are discarded with `let _ =`.

### 1.4 `rustango` 0.90.0 and `ferro-rs` 0.3.10

**rustango** is a Django-style framework whose `tenancy` module is about 73k lines. It supports
database-per-tenant (Postgres/MySQL/SQLite) and schema-per-tenant on Postgres only. In schema
mode each tenant gets **its own LOGIN role**, because, in the code's own comments, `search_path`
alone "kept nothing out" and `SET ROLE` can be undone from tenant SQL. It has **the best pool
layer of the group**:

- An LRU of per-tenant pools.
- A semaphore limiting how many pools are built concurrently, plus a per-minute build rate limit,
  so a reconnect storm gets a 503 with `Retry-After` instead of taking the database down.
- At boot it compares the worst-case connection count with the server's `max_connections` and
  fails if it doesn't fit.
- Prewarming and invalidation.
- A tenant whose migrations failed is served as a 503 maintenance response.
- The header resolver is left out of the standard chain: "a client header must not pick the
  tenant on a host nobody registered".

What it lacks:

- There is no global limit; the budget is `cache × pool`.
- **The tenant is not in a task-local** (only a log label is).
- The tenant is not carried into `spawn` or jobs; each job calls `with_tenant` by hand.
- Its "for each tenant" is sequential.
- There is no lifecycle event bus and no isolation harness.
- It is tied to rustango's ORM, admin and registry.

**ferro-rs** is a Laravel-style framework with about 2.4k lines of tenancy code. It only does
single-database tenancy (a `tenant_id` column per row, via SeaORM); there is no
database-per-tenant and no pool logic. Good ideas:

- A configurable `TenantFailureMode`.
- The JWT resolver builds on the authentication middleware that runs before it.
- The worker reloads the tenant by id, and the job fails if the tenant no longer exists.
- `tenant_id` is injected server-side, never taken from the request body.

Concrete problems:

- The lookup cache uses one `String` key space for both slug and id. The slug `"42"` collides
  with the tenant whose id is 42, which can return the wrong tenant.
- `current_tenant()` calls `try_read()` on an `RwLock` and returns `None` under contention, which
  is indistinguishable from "no tenant".
- Resolvers return `Option`, so a database error looks the same as "not found".
- `TenantScope` calls `panic!` outside a tenant scope.

Lessons for us:

- **Typed cache keys**, never shared string key spaces.
- Three-state resolver results: error, not applicable, found.
- No locks on the hot path of the context. Ours is immutable: an `Arc`, no lock.

### 1.5 Lessons from other ecosystems

Mature multi-tenancy libraries in dynamic languages share a model we keep: a tenant record,
resolvers, lifecycle events, bootstrappers, three isolation modes, and fleet commands. Their
recurring bugs come from two sources, and both shaped this design:

- **Global mutable state.** Initializing tenancy switches the process's default connection,
  cache prefix and so on, and something must switch it back.
  - A queue worker that doesn't revert runs the next job, even a central one, with the previous
    tenant's database.
  - A later job for the same tenant can skip initialization and reuse stale state.
  - Code that names a connection explicitly isn't switched at all.

  Here the context is immutable and task-scoped (§5): a job without a `TenantEnvelope` has no
  tenant, each job gets its own scope, and there is no "default" connection, only `CentralDb` and
  `TenantDb`.
- **Isolation enforced in the ORM.** Query scopes miss raw queries and uniqueness checks.
  Here isolation is enforced by the connection: a tenant database, a `search_path`, or RLS (§7.4).

Other footguns we avoid by construction:

- Central routes reachable from tenant domains: `CentralOnlyLayer` rejects a request whose host
  resolves to a tenant.
- Connection settings injectable through tenant attributes: `DatabaseLocation` is a closed set.
- Resolver caches invalidated only by some events: `.cached(ttl)` is invalidated by every
  `Updated`/`Deleted`.
- With RLS, PgBouncer in transaction mode can leak the session variable between tenants:
  `transaction_pooler()` allows only transactions, with `SET LOCAL` (§7.4).
- Fleet loops where one error aborts the rest: `for_each_tenant` has bounded concurrency and
  `continue_on_error` from day one.

### 1.6 Research conclusion

No existing option has all of the following:

1. a framework-agnostic core plus Tower;
2. data access that is fail-closed **by type**;
3. a pool with a **hard global connection budget**;
4. cheap propagation to `spawn` and jobs;
5. concurrent fleet operations with reports;
6. a reusable isolation harness that runs against real Postgres in CI.

That is the gap.

---

## 2. Design principles

1. **Fail-closed by type, not by convention.** Without a tenant there is no way to get a handle
   to the tenant database: the function returns `Err(NoTenant)`. There is no "default pool" to
   fall back to. The central connection is a **different type** (`CentralDb`), so mixing the two
   is a compile error, not something code review has to catch.
2. **No global mutable state.** No `static` holding the current tenant. The context lives in a
   `task_local!` and in the request extensions; when the scope ends, it is gone.
3. **Adding tenancy does not force a rewrite.** For an existing app the change is: add a layer,
   and change `State<PgPool>` to `TenantDb` in the handlers that touch tenant data. Handlers
   that don't touch tenant data stay as they are.
4. **Small core, thin integrations.** If an integration needs something the core doesn't expose,
   the core gets fixed; integrations don't work around it.
5. **Operable.** Metrics, `tracing` spans carrying `tenant_id`, explicit limits, and per-tenant
   reports for fleet operations.
6. **No `unsafe`.** `#![forbid(unsafe_code)]` in every crate. None is needed.

---

## 3. Workspace and features

```
tenantry/
├── crates/
│   ├── tenantry/          # core: types, traits, context, lifecycle, events, jobs
│   ├── tenantry-postgres/ # driver-independent: names, isolation SQL, RLS policies and audit
│   ├── tenantry-sqlx/     # sqlx adapter: pools, TenantDb, provisioning, migrations, store
│   ├── tenantry-tower/    # Layer/Service: resolves the tenant per request
│   ├── tenantry-axum/     # Axum extractors and ergonomics
│   └── tenantry-test/     # isolation harness (published)
├── examples/              # one working example per milestone
├── docs/{design.md, journal/}
└── docker-compose.yml     # Postgres for integration tests
```

| Crate | Features | Default |
|---|---|---|
| `tenantry` | `http` (resolvers over `http::request::Parts`, including the bearer token resolver), `jwt-jsonwebtoken` (ready-made `JwtVerifier`), `serde` | `http` |
| `tenantry-postgres` | — (no driver) | — |
| `tenantry-sqlx` | `store` (`PgTenantStore`) | `store` |
| `tenantry-tower` | — (depends on `tenantry/http`) | — |
| `tenantry-axum` | `sqlx` (the `TenantDb` extractor) | `sqlx` |

Core dependencies: `tokio` (`rt`, `sync`, `macros` only), `thiserror`, `tracing`, `futures-core`,
`pin-project-lite`, and optionally `http` and `serde`. **No `async-trait`**: we use native
`async fn` in traits (see §5.1).

---

## 4. Domain model

### 4.1 `TenantId`

```rust
/// Validated tenant identifier: `[a-z0-9][a-z0-9_-]{0,62}`.
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantId(Arc<str>);

impl TenantId {
    pub fn new(s: impl AsRef<str>) -> Result<Self, InvalidTenantId>;
    pub fn as_str(&self) -> &str;
}
impl FromStr for TenantId { /* ... */ }
impl From<uuid::Uuid> for TenantId { /* feature "uuid" */ }
```

**Decision: one concrete type, not a generic associated `type Id`.** The ID ends up in database
names, cache keys, logs and job payloads. A single type validated at construction makes all of
those uses safe without repeating validation: there is no way to build a `TenantId` that injects
SQL into a `CREATE DATABASE`. Numeric and UUID IDs convert into it. `Arc<str>` makes cloning an
atomic increment rather than a string copy.

### 4.2 `Tenant`

```rust
/// A tenant record. Your own type (a struct you load from the central DB).
pub trait Tenant: Send + Sync + 'static {
    fn id(&self) -> &TenantId;
}
```

Users bring their own struct (`Hotel`, `Account`, `Organization`…). Extra capabilities are separate
traits (`TenantWithDatabase`):

```rust
// in tenantry-sqlx
pub trait TenantWithDatabase: Tenant {
    /// Where this tenant's data lives. Default: database `{prefix}{id}` on the template server.
    fn database(&self) -> DatabaseLocation { DatabaseLocation::Default }
}
```

**Rust note: `Send + Sync + 'static`.**

- `Send` means a value can be moved to another thread.
- `Sync` means it can be shared by reference between threads. Tokio's multi-threaded runtime moves
  tasks between threads, so everything that lives in the context must be `Send + Sync`.
- `'static` means "borrows nothing with a limited lifetime". The tenant has to be able to outlive
  the request that resolved it, for example inside a `spawn`.

### 4.3 `TenantStore` — where tenants live

```rust
pub trait TenantStore: Send + Sync + 'static {
    type Tenant: Tenant;

    fn find(&self, id: &TenantId)
        -> impl Future<Output = Result<Option<Self::Tenant>, StoreError>> + Send;
    fn find_by_domain(&self, host: &str)
        -> impl Future<Output = Result<Option<Self::Tenant>, StoreError>> + Send;
    /// Streams every tenant (for fleet operations). Must not load everything in memory.
    fn all(&self) -> impl Stream<Item = Result<Self::Tenant, StoreError>> + Send + '_;
    fn insert(&self, t: &Self::Tenant) -> impl Future<Output = Result<(), StoreError>> + Send;
    fn delete(&self, id: &TenantId) -> impl Future<Output = Result<(), StoreError>> + Send;
}
```

Bundled implementations: `InMemoryStore` (tests) and `tenantry_sqlx::PgTenantStore` (a `tenants`
table plus a `tenant_domains` table in the central database, with the migration included). Any
other source, such as an API or an existing table in your app, takes five methods to implement.

---

## 5. Core public API

### 5.1 A note on `async fn` in traits

Since Rust 1.75 you can write `async fn` in traits, with one catch: the returned `Future` is not
guaranteed to be `Send`, so it can't be used from `tokio::spawn`. That is why the signatures above
use the desugared form `fn x(..) -> impl Future<Output = ..> + Send`. Implementors can still write
`async fn x(..)`, and the compiler checks that the future is `Send`.

The cost: these traits are **not object-safe**, so `Box<dyn TenantResolver>` is not possible. We
solve that the way Tower does: **static composition with combinators** (`a.or(b)`), which produces
a concrete type that is dispatched without a vtable. Where `dyn` is really needed (the list of
event listeners, registered at runtime), an internal "erased" trait returns
`Pin<Box<dyn Future>>`.

### 5.2 Resolution (identification)

```rust
pub struct Resolved<T> { pub tenant: T, pub trust: Trust }

pub enum Resolution<T> {
    /// This resolver identified the tenant (and says how much to trust that).
    Found(Resolved<T>),
    /// This resolver does not apply to the request (e.g. no header present, central domain).
    Skip,
}

pub trait TenantResolver<Req: ?Sized>: Send + Sync + 'static {
    type Tenant: Tenant;
    /// The lowest trust this resolver can produce. Drives the authorization requirement (§9.2).
    fn trust(&self) -> Trust;

    fn resolve(&self, req: &Req)
        -> impl Future<Output = Result<Resolution<Self::Tenant>, ResolveError>> + Send;
}

pub enum Trust {
    /// Derived from routing the operator controls (Host on a verified domain).
    Routing,
    /// Derived from a cryptographically verified credential (JWT signature checked).
    Verified,
    /// Derived from raw client input (header, path, query). Needs an authorizer.
    Untrusted,
}
```

`ResolveError::NotFound` (an identifier is present but no such tenant exists) **stops the chain**:
the next resolver is not tried. Otherwise a header could "rescue" an invalid subdomain.

Bundled resolvers (feature `http`). They operate on `http::request::Parts`, which is not a
framework but the vocabulary type shared by the whole ecosystem:

```rust
DomainResolver::new(store)                         // exact Host → tenant_domains (Trust::Routing)
SubdomainResolver::new(store, ["example.com"])     // {id}.example.com          (Trust::Routing)
HeaderResolver::new(store, "x-tenant")             //                           (Trust::Untrusted)
PathResolver::new(store, "/t/{tenant}")            // configurable pattern      (Trust::Untrusted)
BearerTokenResolver::new(store, verifier)          // VERIFIED bearer token     (Trust::Verified)
```

Combinators:

```rust
let resolver = DomainResolver::new(store.clone())
    .or(SubdomainResolver::new(store.clone(), ["example.com"]))
    .cached(Duration::from_secs(30));             // feature "cache", invalidated by events

// Defense in depth: the token's tenant MUST match the subdomain's tenant.
let api_resolver = SubdomainResolver::new(store.clone(), ["api.example.com"])
    .must_match(BearerTokenResolver::new(store.clone(), verifier));
```

`must_match` is new compared with the libraries analysed: it stops a valid token for
tenant A from being used against `b.example.com`.

**Safe Host handling.** Domain resolvers use `HostSource`. By default it reads only `Host` or
`:authority`, and rejects duplicate Host headers or a Host that differs from the authority.
`X-Forwarded-Host` is read only with an explicit `HostSource::trusted_proxy(...)`.

`BearerTokenResolver` **never decodes an unverified token**. It takes an `impl TokenVerifier`, a
one-method trait that verifies the token and returns its tenant. A ready-made `jsonwebtoken`
verifier is planned behind a feature.

### 5.3 Tenant context

```rust
/// The initialized tenancy for one tenant. Cheap to clone (Arc).
#[derive(Clone)]
pub struct TenantContext { /* Arc<Inner> */ }

impl TenantContext {
    pub fn id(&self) -> &TenantId;
    pub fn tenant<T: Tenant>(&self) -> Result<&T, TenancyError>;      // downcast; errors on type mismatch
    pub fn get<R: Send + Sync + 'static>(&self) -> Result<&R, TenancyError>; // resources from bootstrappers
}

// Free functions that read the task-local:
pub fn current() -> Result<TenantContext, TenancyError>;              // Err(NoTenant) if none
pub fn current_tenant<T: Tenant>() -> Result<Arc<T>, TenancyError>;
pub fn try_current() -> Option<TenantContext>;                        // for "universal" code
```

See §6 for how the context propagates.

### 5.4 `Tenancy` — the entry point

```rust
pub struct Tenancy<S: TenantStore> { /* Arc<Inner> */ }

impl<S: TenantStore> Tenancy<S> {
    pub fn builder(store: S) -> TenancyBuilder<S>;
    pub fn store(&self) -> &S;

    /// Initialize tenancy for `tenant`, run `fut` inside it, end tenancy.
    pub async fn run<F: Future>(&self, tenant: S::Tenant, fut: F) -> Result<F::Output, TenancyError>;
    /// Same, loading the tenant from the store first (fails if it no longer exists).
    pub async fn run_by_id<F: Future>(&self, id: &TenantId, fut: F) -> Result<F::Output, TenancyError>;
    /// Explicit central scope: inside it, `current()` returns `Err(CentralScope)`, not NoTenant.
    pub async fn central<F: Future>(&self, fut: F) -> F::Output;

    /// Lower level, for integrations: build the context without entering it.
    pub async fn initialize(&self, tenant: S::Tenant) -> Result<TenantContext, TenancyError>;
    pub async fn end(&self, ctx: TenantContext, reason: EndReason);

    /// Fleet runs — see §8.
    pub fn for_each_tenant(&self) -> FleetRun<'_, S>;

    pub async fn create(&self, tenant: S::Tenant) -> Result<(), TenancyError>;
    pub async fn delete(&self, id: &TenantId) -> Result<(), TenancyError>;

    /// Integrations fire their own events (DatabaseCreated, Migrated) through this.
    pub async fn dispatch(&self, event: &TenancyEvent<'_>) -> Result<(), TenancyError>;
}

let tenancy = Tenancy::builder(store)
    .bootstrapper(SqlxBootstrapper::new(pools.clone()))
    .bootstrapper(TracingBootstrapper)          // adds tenant_id to the current span
    .listener(on_created(provision_and_migrate(pools.clone(), MIGRATOR)))
    .build();
```

### 5.5 Bootstrappers

```rust
pub trait Bootstrapper: Send + Sync + 'static {
    /// Prepare tenant-scoped resources and put them in the context being built.
    /// The tenant is available as `ctx.tenant()`.
    fn bootstrap(&self, ctx: &mut ContextBuilder)
        -> impl Future<Output = Result<(), BoxError>> + Send;
    /// Undo external side effects. Most bootstrappers don't need it (§6.4).
    fn revert(&self, ctx: &TenantContext) -> impl Future<Output = ()> + Send { async {} }
}
```

**Nothing global to restore.** In frameworks with process-wide state, a database bootstrapper
*changes the global default connection* and `revert()` restores it. In `tenantry`, a bootstrapper **inserts a resource
into the context** (`ctx.insert(TenantDbHandle { .. })`) and code reads it from there. There is
nothing global to restore. `revert` exists only for external side effects, such as metrics or
notifying another service.

Order: bootstrappers run in registration order. If one fails, the ones before it are reverted in
reverse order and initialization fails (as in `tenancy`).

**Lazy bootstrapping.** `SqlxBootstrapper` opens no connections; it inserts a cheap handle. A
connection is requested only when the handler calls `db.acquire()`, so a request that never touches
the database never costs a connection.

### 5.6 Events

```rust
#[non_exhaustive]
pub enum TenancyEvent<'a> {
    Creating { tenant: &'a dyn AnyTenant },          // can veto
    Created { tenant: &'a dyn AnyTenant },           // blocking: an error rolls back creation
    Initializing { tenant: &'a dyn AnyTenant },       // can veto (e.g. maintenance mode)
    Initialized { ctx: &'a TenantContext },
    Ending { ctx: &'a TenantContext, reason: EndReason },
    Ended { id: &'a TenantId, reason: EndReason },
    DatabaseCreated { id: &'a TenantId },
    Migrated { id: &'a TenantId, versions: &'a [i64] },
    Deleting { id: &'a TenantId },                    // can veto
    Deleted { id: &'a TenantId },
}

#[non_exhaustive]
pub enum EndReason { Completed, Panicked, Cancelled }

pub trait Listener: Send + Sync + 'static {
    fn handle(&self, event: &TenancyEvent<'_>) -> impl Future<Output = Result<(), BoxError>> + Send;
}
```

The error policy is explicit, unlike `let _ =`:

- An error in a *blocking* event — `Creating`, `Created`, `Initializing`, `Deleting` — **aborts the
  operation**. `Created` is blocking because provisioning hangs off it: if a listener fails there,
  the tenant record is deleted again, so a tenant whose database couldn't be created never exists.
- An error in any other event is logged with `tracing::error!` and counted in a metric, and the
  operation carries on, because it already happened.

`#[non_exhaustive]` lets us add events without a semver break.

Provisioning on creation (create the database, migrate it, seed it) is a composed listener:
`on_created(provision().then(migrate(M)).then(seed(f)))`. It is synchronous by default: creating a
tenant doesn't finish until its database is ready (fail-closed).

### 5.7 Errors

```rust
#[non_exhaustive]
#[derive(Debug, thiserror::Error)]
pub enum TenancyError {
    #[error("no tenant in the current context")]  NoTenant,
    #[error("code ran in an explicit central scope")] CentralScope,
    #[error("tenant not found")]                   NotFound,      // same public message as Forbidden
    #[error("tenant not found")]                   Forbidden,
    #[error("tenant is in maintenance")]           Maintenance,
    #[error(transparent)] Store(#[from] StoreError),
    #[error("bootstrapper `{bootstrapper}` failed for tenant `{tenant}`")]
    Bootstrap { bootstrapper: &'static str, tenant: TenantId, #[source] source: BoxError },
    #[error("listener rejected the `{event}` event")]
    Listener { event: &'static str, #[source] source: BoxError },
    // ...
}
```

`NotFound` and `Forbidden` share a message and an HTTP status (404) so tenants can't be
enumerated. Logs and metrics tell them apart.

---

## 6. Context propagation

### 6.1 Mechanism: `tokio::task_local!`

```rust
tokio::task_local! {
    static CURRENT: Scope;   // enum Scope { Tenant(TenantContext), Central }
}
```

**Why `task_local` and not `thread_local`.** In Tokio, a task (a `Future`) can start on one thread,
suspend at an `.await` and resume on another. A `thread_local` would "see" the tenant of another
task that ran on that thread: a cross-tenant leak. A `task_local` is attached to the **future**.
`CURRENT.scope(ctx, fut)` wraps `fut`, and every time Tokio polls it, it installs the value and
removes it on return. No other task can see it.

**Why it isn't generic.** A `static` can't be generic over the tenant type. So the context stores
the tenant as `Arc<dyn Any + Send + Sync>` and `tenant::<T>()` downcasts it. The runtime check
costs next to nothing, and a type mismatch returns an error, not a panic.

### 6.2 Requests

`tenantry-tower` resolves the tenant, calls `tenancy.initialize()`, stores the `TenantContext` in
the request extensions, and runs `CURRENT.scope(ctx, inner.call(req))`.

**The response body.** The service future completes when the response *headers* are ready. A
streaming body (SSE, large files, gRPC streams in Tonic) is polled **afterwards**, outside the
scope. So the layer also wraps the body in a `TenantBody` that re-installs the context on every
`poll_frame` (with `LocalKey::sync_scope`). None of the crates analysed does this.

### 6.3 `tokio::spawn` and `spawn_blocking`

`tokio::spawn(fut)` creates a new task **without** the task-local. That is deliberate in Tokio, and
for us it means spawned code fails with `NoTenant`: it fails closed and never uses another tenant's
data. To carry the context over:

```rust
// 1. Drop-in helpers
tenantry::spawn(async move { ... });              // captures current() and re-installs it
tenantry::spawn_blocking(move || { ... });        // same for the blocking pool (sync_scope)

// 2. An extension in the style of tracing::Instrument, for JoinSet, select!, etc.
use tenantry::FutureExt as _;
join_set.spawn(work().in_current_tenant()?);      // Err(NoTenant) if there is no context
join_set.spawn(work().in_tenant(ctx.clone()));
```

Propagation is cheap: it clones an `Arc`, and the bootstrappers don't run again (unlike `tenancy`).
The child task keeps the context alive while it runs, and with it the *lease* on its pool (§7), so
the pool can't be evicted from under it.

**Help against forgetting:** we document a `clippy.toml` rule for applications
(`disallowed-methods = ["tokio::spawn", "tokio::task::spawn_blocking"]` with the message "use
tenantry::spawn"), and the test harness includes a check for this (§10).

### 6.4 End of scope, cancellation and panics

`Tenancy::run` ends in one of four states (`EndReason`). Because the context is immutable and scoped
to the future, **there is no state to "revert" so that the next unit of work starts clean**: that
happens automatically. External side effects (`Bootstrapper::revert`, the `Ending`/`Ended` events)
are handled like this:

- **Completed:** they run inline with `.await`. (Whether the future's *output* is an error is the
  caller's business; tenancy ended normally either way.)
- **Panicked:** the panic is caught with `catch_unwind` on the future
  (`futures::FutureExt::catch_unwind`), the reverts run, and the panic is resumed.
- **Cancelled** (the future is dropped, e.g. the client closed the connection): Rust has no
  *async drop*, so the guard's `Drop` does a `tokio::spawn` of the revert with the context. This is
  best-effort and documented: `revert` implementations can't assume they finish before the next
  request starts.

### 6.5 Background jobs

```rust
/// What goes into the queue: the tenant id, never the tenant data.
#[derive(Serialize, Deserialize)]
pub struct TenantEnvelope<J> {
    pub tenant: TenantId,
    pub job: J,
}

impl<J> TenantEnvelope<J> {
    /// Capture the current tenant. Err(NoTenant) if called outside a tenant scope.
    pub fn capture(job: J) -> Result<Self, TenancyError>;
}

// On the worker side:
tenancy.run_job(envelope, |job| async move { handle(job).await }).await
```

`run_job` works like `run_by_id`:

- It **reloads the tenant from the store** rather than trusting serialized data, which may be stale.
- It initializes a fresh context **for every job** and ends it afterwards.
- If the tenant was deleted, it returns `JobError::TenantGone`, which the integration turns into
  "permanent failure, don't retry".

Initializing per job and reverting when done isn't a rule you have to follow here: it is the only way the API works. The apalis integration (a later phase)
will be a Tower `Layer` of about 50 lines on top of `run_job`, since apalis is built on Tower
services.

---

## 7. Pool strategy (`tenantry-sqlx`)

### 7.1 The problem

Postgres uses one process per connection. Managed services (RDS, Cloud SQL, Azure) set
`max_connections` from the instance's memory, typically a few hundred on small instances. With a
database per tenant and a pool per database, 1,000 tenants × 5 connections blows well past that.
What has to be bounded is the number of **connections open on the server**, not only the ones in
use.

### 7.2 Design: a connection budget with reservations

```rust
let pools = TenantPools::builder()
    .admin_url(env::var("DATABASE_ADMIN_URL")?)   // for CREATE/DROP DATABASE
    .tenant_options(app_role_options)   // optional: a less privileged role for tenant connections
    .global_max_connections(300)        // total budget for this process
    .per_tenant_max_connections(4)
    .idle_timeout(Duration::from_secs(60))
    .pool_idle_ttl(Duration::from_secs(300)) // pool unused → closed
    .acquire_timeout(Duration::from_secs(5))
    .build()?;
```

- **Reservation before creation.** Each tenant pool **reserves** `per_tenant_max` units of the
  global budget (a `tokio::sync::Semaphore` with `global_max` permits) **before** it is created.
  The sum of connections that can be open therefore never exceeds `global_max`. That is a
  guarantee, not a heuristic. With 300/4, 75 pools can be alive at once.
- **LRU eviction.** If there is no budget left, the **least recently used pool that is not in use**
  is evicted.
- **Release after close.** A reservation is released **when `pool.close().await` completes**, that
  is, once its connections are actually closed on the server, not when the pool leaves the cache.
  Otherwise there would briefly be more real connections than the budget.
- **Back-pressure.** If every pool is in use and there is no budget, `acquire` waits up to
  `acquire_timeout` and then returns `Error::Exhausted`. The LRU never grows past the cap (the
  `laravel-tenanted` limit is *soft*).
- **Single-flight.** If 50 cold requests for the same tenant arrive at once, **one** pool is built
  and the rest wait for it (an async `OnceCell` per entry).
- **Idle TTL.** A pool unused for `pool_idle_ttl` closes itself and returns its reservation.
- **Storm protection** (an idea from rustango). A semaphore caps how many pools are built
  concurrently (`max_concurrent_pool_builds`, default 8). After a deploy, 2,000 cold tenants don't
  open 2,000 TLS handshakes against the database at once.
- **Boot check.** `TenantPools::verify(replicas)` reads `SHOW max_connections` and fails if `global_max × expected_replicas` plus the central pool doesn't fit.
- **Metrics** (optional `metrics` feature): live pools, reservations in use, evictions, acquire
  wait time, pool builds.

**Rust note: "in use" is defined by leases.** The cache stores `Arc<PoolEntry>`, and every
`TenantDbHandle` in a context holds a clone of that `Arc` (a *lease*). A pool can be evicted only
if nobody else holds a clone (`Arc::strong_count == 1`), and this is checked under the cache lock,
so there is no race. Active requests, tasks spawned with the context and running jobs keep the pool
alive without manual counters, and `Drop` releases the lease even on a panic or cancellation.

**Why not sqlx's `PoolOptions::parent`.** sqlx 0.9 has a "parent pool" that shares a semaphore, but
it is marked `#[doc(hidden)]` and documented as an internal API. It is not a stable contract, so we
don't use it.

**Why a reservation budget rather than a semaphore on in-use connections.** A semaphore around
`acquire()` limits connections *in use*, but idle connections stay open on the server, and sqlx
exposes no "connection closed" hook to count them down. Per-pool reservations over-provision a
little (a pool with one open connection still reserves 4); that is the price of the guarantee, and
it is tuned with `per_tenant_max_connections`. In practice this combines with PgBouncer or RDS
Proxy, which will be documented.

### 7.3 Fail-closed access

```rust
/// The current tenant's database, whichever isolation strategy is in use.
pub struct TenantDb { /* tenant id + strategy target + lazily taken pool lease */ }
impl TenantDb {
    pub fn current() -> Result<TenantDb, Error>;               // Err(NoTenant) outside a scope
    pub async fn acquire(&self) -> Result<TenantConnection, Error>;   // derefs to PgConnection
    pub async fn begin(&self) -> Result<TenantTransaction, Error>;    // derefs to PgConnection
}
```

There is no "default" pool to fall back to. `TenantDb` comes either from a tenant scope (put there
by `SqlxBootstrapper`) or from `Isolation::tenant_db(&tenant)` in manual mode. A tenant whose
database name is invalid makes initialization fail instead of falling back to the central
database.

An extra check, on by default: when a tenant connection is opened in database-per-tenant mode,
`after_connect` compares `current_database()` with the expected name.

### 7.4 Three isolation strategies

`Isolation` is an enum with one variant per strategy; application code only sees `TenantDb`.

| | `Database(TenantPools)` | `Schema(SchemaPerTenant)` | `RowLevel(RowLevel)` |
|---|---|---|---|
| Tenant data | its own database | its own schema | shared tables + tenant column |
| Pools | one per tenant, budgeted (§7.2) | one shared pool | one shared pool |
| Per-checkout setup | none | `search_path` = tenant schema | `tenantry.tenant_id` = tenant id |
| Provisioning | `CREATE DATABASE` | `CREATE SCHEMA` | nothing |
| Migrations | per tenant | per tenant, inside the schema | once, centrally |
| Deprovisioning | drain the pool, `DROP DATABASE … WITH (FORCE)` | `DROP SCHEMA … CASCADE` | the application's (FK cascades) |

**Tenant-aware shared pools.** In both shared modes the pool itself applies the tenant. sqlx runs
its pool hooks inside the future of the task that acquires a connection, so they can read that
task's tenant context:

- `after_connect` (new connections) and `before_acquire` (idle ones) set the tenant of the current
  scope, using `set_config` with bind parameters, never string formatting;
- `after_release` clears it before the connection goes back to the pool. If clearing fails, the
  connection is closed instead of reused.

Idle connections therefore never carry a tenant, and a task without one, such as a plain
`tokio::spawn` that didn't propagate the context, gets a connection with none: it fails closed,
and never gets the wrong tenant. Anything that takes a `PgPool` (plain sqlx, SeaORM, other
libraries) is isolated inside a tenant scope with no integration code. `TenantDb::pool()` hands
that pool out, and refuses outside the tenant's own scope. `TenantDb::acquire()` also applies the
setting explicitly when it's used outside the scope (manual mode). `begin()` scopes the setting to the transaction (`SET LOCAL` semantics), so
PostgreSQL discards it at commit or rollback. A connection with no tenant has:

- in schema mode, `search_path` = a schema that doesn't exist, so an unqualified table name fails
  instead of resolving somewhere unexpected;
- in row-level mode, an empty `tenantry.tenant_id`, so policies match no rows and inserts fail.

**Why RLS for single-database mode.** Scoping queries in the ORM misses raw queries
and uniqueness checks. We have no
ORM to hook into, and a filter the application must remember is a filter someone forgets.
PostgreSQL Row-Level Security moves the rule into the database:

- `rls::policy_sql(table, column, type)` generates the migration SQL: a column default from the
  setting, `ENABLE` and `FORCE ROW LEVEL SECURITY`, and one policy with `USING` and `WITH CHECK`.
- `RowLevel::build` refuses a role that bypasses RLS (superuser or `BYPASSRLS`) unless
  `allow_rls_bypass()` is called, which is meant for tooling only.
- `rls::audit` lists tables that have the tenant column but no complete protection. Run it in a
  test or at startup.

**Transaction-mode poolers.** PgBouncer (`pool_mode = transaction`), RDS Proxy and similar may run
consecutive statements of one client connection on different server connections, so a setting on
a bare connection is unsafe there. `transaction_pooler()` makes `acquire()` fail with
`TransactionRequired`; tenant work goes through `begin()`. In that mode the pool hooks never set a
tenant, and `TenantDb::pool()` also fails, so an ORM can't be handed a pool that only looks
isolated.

**ORM independence.** Isolation is a property of the connection, not of the query layer, so no
ORM needs a plugin. The design has three layers:

1. **`tenantry-postgres`:** the SQL and name rules, with no driver.
2. **Driver adapters, as separate crates:** `tenantry-sqlx` today. It also covers SeaORM, which
   runs on sqlx 0.9 and accepts our pool through `SqlxPostgresConnector::from_sqlx_postgres_pool`.
   Adapters for tokio-postgres or Diesel can come later, and they'd execute the same SQL.
3. **Optional ORM ergonomics:** never the security boundary.

We rejected per-ORM feature flags. They would reimplement isolation once per ORM, which is how
ORM-level scoping ends up with gaps. They would also tie one crate to every ORM's major
versions.

**Limits of schema mode.** It stops code that forgets the tenant. It doesn't stop code that names
another tenant's schema explicitly, since all tenants share one role. Per-tenant roles are the
planned defense in depth (§9.3).

**`AssertSqlSafe`.** sqlx 0.9 refuses SQL built at runtime unless it is wrapped in
`AssertSqlSafe`. Only DDL needs it here (`CREATE`/`DROP DATABASE` and `SCHEMA`, which take no bind
parameters), and each use splices only names that were validated and then quoted.

---

## 8. Provisioning, migrations and fleet operations

```rust
// Provisioning: the Provisioner listener on `Created`, or directly.
isolation.provision(&tenant).await?;    // CREATE DATABASE / CREATE SCHEMA
isolation.migrate(&tenant, &MIGRATOR).await?;
isolation.deprovision(&tenant).await?;  // drains the pool, then DROP DATABASE … WITH (FORCE)

// Per-tenant migrations: the usual sqlx Migrator, in a separate directory.
static TENANT_MIGRATIONS: Migrator = sqlx::migrate!("./migrations/tenant");

// Migrate every tenant (tenantry_sqlx::MigrateFleet)
let report = tenancy.for_each_tenant()
    .concurrency(8)
    .only([id_a, id_b])            // a subset
    .continue_on_error()
    .migrate(isolation, &TENANT_MIGRATIONS)
    .await?;

// Run any closure for every tenant, with the tenant context installed
let report = tenancy.for_each_tenant()
    .concurrency(16)
    .run(|ctx| async move {
        let mut tx = TenantDb::current()?.begin().await?;
        sqlx::query("UPDATE settings SET …").execute(&mut *tx).await?;
        tx.commit().await?;
        Ok(())
    })
    .await;

report.succeeded(); report.failed(); report.skipped(); // per tenant, with durations
```

- **Safe database names.** Database names come from a validated `TenantId` and are also quoted as
  identifiers (`quote_ident`). `CREATE DATABASE` doesn't accept bind parameters (`$1`), so this is
  critical.
- **Explicit drops.** Nothing drops a database or schema unless the application calls
  `deprovision`, or opts in with `Provisioner::deprovision_on_delete()`. Before dropping, the tenant's pool
  is drained: it waits for leases, with a timeout, as `laravel-tenanted` does.
- **Concurrency bounded twice:** by `concurrency(n)` and by the global connection budget, since each
  tenant in the fleet run takes a reservation like any other. A fleet run on a worker can't
  take the database down.
- **Migration locking.** sqlx already takes an advisory lock per database while migrating, so two
  replicas migrating at the same time don't collide (tested).
- **`create` is all-or-nothing.** If a step after the `INSERT` fails (provisioning, migration),
  the `Provisioner` removes what it created and returns the error, and `create` deletes the
  record. No half-created tenants.
- **Templates.** `CREATE DATABASE ... TEMPLATE tenant_template` copies an already-migrated
  database. It is much faster than migrating from scratch, and optional.
- **No CLI in v0.1.** These are library functions; `examples/fleet.rs` shows a fleet migration and
  a fleet run, to wrap in whatever CLI the application already has.

---

## 9. Security

### 9.1 Threat model (summary)

| Threat | Mitigation |
|---|---|
| Code running without a tenant uses another tenant's data or the central DB | No default; `TenantDb::current()` → `Err`. `CentralDb` is a different type. |
| Context lost across `spawn` | Fail-closed, plus helpers, a `clippy.toml` lint and a harness check. |
| Context leaking between tasks or jobs | `task_local` (not `thread_local`); a fresh context per job; no global state. |
| Streaming body outside the scope | `TenantBody` re-installs the context. |
| Host spoofing / proxies | Strict `HostSource`; XFH only behind an explicitly trusted proxy. |
| Tenant selected by client input | `Trust::Untrusted` requires an `Authorizer` (or an explicit opt-in); in `release` builds the builder fails without one. |
| Tenant A's token used on tenant B's domain | `must_match`. |
| Tenant enumeration | NotFound and Forbidden → the same 404. |
| SQL injection in DDL | Validated `TenantId` + `quote_ident`. |
| Wrong pool | `after_connect` checks `current_database()` (debug/tests; optional in prod). |
| Exhausting database connections | Global reservation budget; back-pressure. |
| Central routes reachable from a tenant domain | `CentralOnlyLayer`. |
| Connection config injectable through tenant data | `DatabaseLocation` with a closed set of fields. |
| Reconnect storm after a deploy | Pool-build semaphore. |
| A reused ID sees stale data | Database and schema per tenant: `deprovision_on_delete` drops the storage. Row-level: `PgTenantStore` retires deleted ids (`StoreError::Retired`) until `release_id`. `CachedStore` forgets a tenant on `Deleted`. |
| A tenant named into a system or sentinel name (`public`, `mysql`, `tenantry_no_tenant`) | `object_name` rejects reserved names; schema mode refuses to start if `tenantry_no_tenant` exists (PostgreSQL) or has tables (MySQL). |
| Session state carried to the next tenant on a shared connection | On release: PostgreSQL closes a connection still in a raw-SQL transaction and runs `DISCARD TEMP` and `pg_advisory_unlock_all()`; MySQL rolls back, and closes a connection that set user variables. |
| Views that read tenant tables as their owner | `rls::audit` reports views without `security_invoker` owned by an RLS-bypassing role, materialized views, and extra permissive policies. |
| Non-canonical ids on numeric RLS columns (`7` vs `007`) | The policy admits only the canonical text of the value. |
| A missing tenant database stalling a shared pool (MySQL) | The hook falls back to the empty database instead of failing (sqlx retries failing hooks until the timeout). |
| Slow requests pinning every tenant pool | One deadline per lease; optional `lease_per_connection()`; documented ceiling of `global / per_tenant` leased pools. |
| One tenant taking a whole shared pool | Optional `max_connections_per_tenant(n)` (`Error::TenantBusy`). |
| One SQLite tenant attaching another's file | `require_attach_disabled()` with SQLite built without `ATTACH`. |

### 9.2 Tenant authorization

```rust
pub trait Authorizer<Req: ?Sized>: Send + Sync + 'static {
    /// Is the caller of `req` allowed to act as `tenant`? Runs before bootstrap.
    fn authorize(&self, req: &Req, tenant: &dyn AnyTenant, trust: Trust)
        -> impl Future<Output = Result<(), BoxError>> + Send;
}
```

### 9.3 Defense in depth (v0.2, planned design)

A Postgres role per tenant (`GRANT` only on its own database), so that even a bug in the library
can't read another tenant's database. `DatabaseLocation` already allows per-tenant credentials, so
the API won't break.

---

## 10. Isolation harness (`tenantry-test`)

Published so users can check their own code:

```rust
#[tokio::test]
async fn bookings_are_isolated() {
    let h = IsolationHarness::builder(isolation)   // any of the three strategies
        .tenants(3)
        .migrator(&TENANT_MIGRATIONS)
        .build().await?;

    // 1. Each tenant in turn writes; it must see its write, and no other tenant may.
    h.assert_isolated(|_| add_booking(), |_| count_bookings()).await;

    // 2. Without a tenant (no scope, or the central scope), the code must fail.
    h.assert_fails_without_tenant(count_bookings).await;

    // 3. Concurrency: interleaved tasks of every tenant check, before and after the code and in a
    //    spawned child, that current() and their connection's database, search_path and RLS
    //    setting are their own; tenant-less tasks on a shared pool must get no tenant.
    h.assert_no_crosstalk(100, |_| async { count_bookings().await.map(drop) }).await;

    h.cleanup().await?;
}
```

The harness tests itself in CI against a real Postgres, including code that leaks (a table every
tenant shares, a table without an RLS policy), which it must report.

---

## 11. End-to-end example (Axum + sqlx)

```rust
use axum::{extract::State, http::StatusCode, routing::get, Json, Router};
use tenantry::{Tenancy, resolvers::{DomainResolver, SubdomainResolver}};
use tenantry_sqlx::{PgTenantStore, TenantPools, SqlxBootstrapper, TenantDb, provision_and_migrate};
use tenantry_tower::TenancyLayer;
use tenantry_axum::CurrentTenant;

static TENANT_MIGRATIONS: sqlx::migrate::Migrator = sqlx::migrate!("./migrations/tenant");

#[derive(Clone, sqlx::FromRow, serde::Serialize, serde::Deserialize)]
struct Hotel { id: tenantry::TenantId, name: String }
impl tenantry::Tenant for Hotel { fn id(&self) -> &tenantry::TenantId { &self.id } }
impl tenantry_sqlx::TenantWithDatabase for Hotel {}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let central = sqlx::PgPool::connect(&std::env::var("DATABASE_URL")?).await?;
    let store = PgTenantStore::<Hotel>::new(central.clone());

    let pools = TenantPools::builder()
        .admin_url(std::env::var("DATABASE_ADMIN_URL")?)
        .database_prefix("tenant_")
        .global_max_connections(300)
        .per_tenant_max_connections(4)
        .build()?;

    let tenancy = Tenancy::builder(store.clone())
        .bootstrapper(SqlxBootstrapper::new(pools.clone()))
        .listener(provision_and_migrate(pools.clone(), &TENANT_MIGRATIONS))
        .build();

    let resolver = DomainResolver::new(store.clone())
        .reserve(["example.com"])
        .or(SubdomainResolver::new(store, ["example.com"]));

    let tenant_routes = Router::new()
        .route("/bookings", get(list_bookings))
        .layer(TenancyLayer::new(tenancy.clone(), resolver)); // fail-closed: 404 without a tenant

    let central_routes = Router::new()
        .route("/signup", axum::routing::post(signup))
        .with_state((tenancy, central));

    let app = Router::new().merge(tenant_routes).merge(central_routes);
    axum::serve(tokio::net::TcpListener::bind("0.0.0.0:3000").await?, app).await?;
    Ok(())
}

#[derive(serde::Serialize, sqlx::FromRow)]
struct Booking { id: i64, guest: String }

// Before: async fn list_bookings(State(pool): State<PgPool>) -> ...
// After:  only the parameter type changes.
async fn list_bookings(
    CurrentTenant(hotel): CurrentTenant<Hotel>,
    db: TenantDb,
) -> Result<Json<Vec<Booking>>, tenantry_axum::Error> {
    tracing::info!(hotel = %hotel.name, "listing bookings");
    let rows = sqlx::query_as("SELECT id, guest FROM bookings").fetch_all(&db).await?;

    // Background work that stays on the right tenant:
    tenantry::spawn(async { audit::record("bookings.listed").await });
    Ok(Json(rows))
}

#[derive(serde::Deserialize)]
struct SignupForm { slug: String, name: String }

async fn signup(
    State((tenancy, _central)): State<(Tenancy<PgTenantStore<Hotel>>, sqlx::PgPool)>,
    Json(form): Json<SignupForm>,
) -> Result<StatusCode, tenantry_axum::Error> {
    let hotel = Hotel { id: form.slug.parse()?, name: form.name };
    // Creating → INSERT into the central DB → Created → CREATE DATABASE → migrations.
    // If anything fails, no half-created tenant is left behind (see §8).
    tenancy.create(hotel).await?;
    Ok(StatusCode::CREATED)
}
```

The `tenantry-axum` extractors (`CurrentTenant<T>`, `Option<CurrentTenant<T>>`, `Db`) read the
`TenantContext` that the layer left in the request extensions. If the layer isn't mounted they
respond with a 500 and a clear message ("TenancyLayer missing") rather than a silent 404: that is a
developer configuration error, not a client error.

In Tonic it is the same `TenancyLayer` (`Server::builder().layer(...)`), and the context is read
with `tenantry::current()`.

---

## 12. What sets tenantry apart

| | `tenancy` | `laravel-tenanted` | rustango | ferro-rs | **tenantry** |
|---|---|---|---|---|---|
| Framework-independent | Yes (Axum only) | No | No | No | **Yes, Tower-first** |
| Postgres database-per-tenant with provisioning | Yes | No (hooks) | Yes | No | **Yes** |
| Fail-closed DB access | No (falls back to central) | Yes (sentinel) | Yes | Mixed (`Allow`, panic) | **Yes, by type** |
| Global connection limit | No | No | Cache × pool + check | — | **Yes, guaranteed** |
| Pool LRU | No | Soft, O(n) | Yes | — | **Hard, with leases** |
| Single-flight / build limit | No | Per-tenant mutex | Semaphore + rate | — | **Both** |
| Tenant in a task-local | Yes | Yes | No | Yes (behind `RwLock`) | **Yes, lock-free** |
| Context across `spawn` | Re-bootstrap | Helper | No | No | **`Arc` clone** |
| Streaming bodies | No | No | No | No | **Yes** |
| Jobs: reload by id, fail if deleted | Manual | Yes | Manual | Yes | **Yes** |
| Resolver trust levels | No | Yes | Header opt-in | No | **Yes, + `must_match`** |
| Concurrent fleet runs with reports | Sequential, aborts | Sequential, report | Sequential, report | — | **Concurrent, report** |
| Published isolation harness | No | Yes (laravel-rust) | No | No | **Yes, generic** |
| Real Postgres in CI | No | — | — | — | **Yes** |

---

## 13. Milestone plan (v0.1)

| Milestone | Scope | Example |
|---|---|---|
| M1 | Workspace, CI (fmt, clippy -D warnings, tests, docs, MSRV), core: `TenantId`, `Tenant`, `TenantStore` (in-memory), context + `spawn`, `Tenancy::run`, bootstrappers, events | `examples/core_only.rs` |
| M2 | HTTP resolvers + combinators + `Authorizer`, `tenantry-tower` (incl. `TenantBody`) | `examples/tower_hello.rs` |
| M3 | `tenantry-sqlx`: three isolation strategies (database, schema, row-level with RLS), `TenantPools` (budget, LRU, single-flight, leases), `TenantDb`, `PgTenantStore`, provisioning and per-tenant migrations | `examples/axum_sqlx.rs` |
| M4 | Migrations, `for_each_tenant`, `TenantEnvelope`/`run_job`, `tenantry-axum` | `examples/fleet.rs`, `examples/jobs.rs` |
| M5 | `tenantry-test`, README (5-minute quickstart), CHANGELOG, 0.1.0 ready to publish | `examples/isolation_tests.rs` |

Each milestone closes with a note in `docs/journal/`.

---

## 14. Open questions

1. **Concrete `TenantId`** (a validated string) instead of a generic associated type. Does that
   fit the ID shapes we expect (UUIDs, integers, slugs)?
2. **Reservation budget** (hard guarantee, some over-provisioning) vs. a semaphore on in-use
   connections (more efficient, no guarantee about idle connections). Recommendation: reservations.
3. **Synchronous creation:** `tenancy.create()` doesn't return until the database is provisioned
   and migrated. Some libraries allow queuing this. Keep it synchronous in v0.1 and add the queued
   variant with the apalis integration?
4. **Mandatory authorizer** for `Untrusted` resolvers (header/path) in `release` builds. This is
   stricter than most libraries. Acceptable?
5. **Reserving names:** publish `0.0.0` placeholders for `tenantry`, `tenantry-sqlx`,
   `tenantry-tower`, `tenantry-axum` and `tenantry-test` on crates.io now?
