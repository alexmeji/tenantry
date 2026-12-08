# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## 2026-12-08: security fixes from the second review

`tenantry` 0.2.2, `tenantry-postgres` 0.2.1, `tenantry-sqlx` 0.2.1, `tenantry-diesel` 0.2.2 and
`tenantry-laravel` 0.2.2. Upgrade with `cargo update`. Details in
[journal 10](docs/journal/10-second-security-review.md).

### Security

- `tenantry-laravel`: a PostgreSQL schema tenant with `extra_search_path(["public"])` migrated
  into `public` when its schema was missing, or recorded its migrations in the central
  `public.migrations`; later tenants then shared those tables. Schemas now migrate on a
  connection with only the schema on the search path, missing storage is never migrated
  (`Error::StorageMissing`), and `tenantry:migrate` refuses ids that aren't in the store.
- `tenantry-laravel`: inside a tenant's connection scope, `Tenancy::run(other, ..)` ran `other`'s
  code on the outer tenant's database. `TenantConnections::run` switches tenants with their
  connection; `TenantConnections::guard()` and `TenantProvisioner` refuse a bare nested run.
- `tenantry-laravel`: a session started under one tenant was honoured under every other. Sessions
  are now bound to their tenant and emptied when replayed on another.
- `tenantry-diesel`: temporary tables and session settings outlived the transaction and reached
  the next tenant on the pooled connection. Connections are now reset before reuse.
- `tenantry-sqlx`: on PostgreSQL shared pools, held cursors and session settings survived the
  release reset; on MySQL schema per tenant, changed session settings (`autocommit = 0`) reached
  the next tenant. Both are now reset or the connection closed. With the Performance Schema off,
  the MySQL user-variable check passed vacuously; `build` now probes it.
- `tenantry`: `must_match` with a bearer token answered `401` for existing tenants and `404` for
  unknown ones, so anyone could list tenants. Both now get `401` on a bad credential.
- `tenantry`: a tenant's custom domain could take over another tenant's subdomain or the central
  domain. `DomainResolver::reserve` excludes your own domains; use it whenever tenants can add
  domains.

### Fixed

- `tenantry`: work a fleet run or a creation starts no longer inherits the caller's tenant scope.
  A spawner that drops a task returns an error instead of panicking, and rolls back a
  half-created tenant. Bootstrappers are reverted when initialization is cancelled or panics,
  and when an `Initialized` listener fails; a panicking `Ending` or `Ended` listener no longer
  skips the reverts.
- `tenantry-laravel`: the MySQL migration lock leaked when a migration failed or was cancelled,
  and tenants with long ids couldn't be migrated (lock names over 64 characters). A relative
  SQLite directory could make provisioning and connections use different files. New SQLite
  files are created with mode `0600`.

`tenantry-tower` 0.2.1 only updates its documentation: its examples reserve the application's
own domains with `DomainResolver::reserve`.

### Added

- `DomainResolver::reserve`, `CachedStore::invalidate_domain`, `JwtVerifier::try_new` (which
  refuses a validation without issuer and audience; `new` is deprecated).
- `tenantry-laravel`: `TenantConnections::run`, `TenantConnections::guard`, `Error::StorageMissing`.

## tenantry-diesel [0.2.1] - 2026-12-08

### Fixed

- `TenantPool::transaction` waited forever for a connection when all of them were in use, since
  the pool had no wait timeout. It now waits up to `TenantPoolBuilder::acquire_timeout` (default
  5 seconds) and fails with the new `Error::Exhausted`.

## [0.2.1] - 2026-12-08

`tenantry` and `tenantry-laravel` only; the other crates stay at 0.2.0.

### Added

- `TenancyBuilder::spawner`: starts the tasks `Tenancy` runs its own work in (a creation's
  `Created` listeners, each tenant of a fleet run) with a function of yours instead of
  `tokio::spawn`, so frameworks that keep their context in task-locals keep it there.
- `tenantry-laravel` provisioning: `TenantProvisioner` creates and migrates a new tenant's
  database, schema or file with Laravel migrations, and removes it all again if any step fails;
  `TenantConnections::{create_storage, drop_storage, migrate}`, the latter under a lock on the
  database server on PostgreSQL and MySQL; `TenantFleet` and the `tenantry:migrate` command migrate
  every tenant; `tenantry_laravel::spawn` for `TenancyBuilder::spawner`.
- `tenantry-laravel`: multi-tenancy for Laravel for Rust. `TenantConnections` registers a Laravel
  connection per tenant (a PostgreSQL or MySQL database, a SQLite file, a PostgreSQL schema, or
  Row-Level Security) under a global connection budget with LRU eviction of idle connections;
  `TenantConnectionLayer` makes it the default connection for the tenant's requests; and
  `TenancyServiceProvider` installs both with `TenancyLayer`, refuses a role that bypasses RLS,
  and warns about database-backed stores that would follow the tenant's connection. Needs Rust
  1.99.

### Fixed

- `tenantry-laravel`: the connection that `verify_role` opens was named `tenantry:role-check`,
  the name a tenant with the id `role-check` would get. Internal connections now use `#`, which a
  tenant id can't contain.

## [0.2.0] - 2026-12-07

### Security

- `PgTenantStore` in 0.1.0 could reuse a retired tenant id. It checked whether an id was retired
  before inserting it, so a delete of the same id that committed while the insert waited on the
  row lock let the insert through, and the new tenant could inherit the old one's rows in a
  shared database. Every store now inserts first and checks retirement in the same transaction.

### Added

- `MySqlTenantStore` and `SqliteTenantStore`, with the same tables, domains, pagination and
  retired ids as `PgTenantStore` (`MYSQL_SETUP_SQL`, `SQLITE_SETUP_SQL`).
- `tenantry_sqlx::invalidation`: triggers on the store's tables and a `LISTEN` task that keep every
  process's `CachedStore` up to date, whether a tenant changed through the store or plain SQL.
- Metrics through the `metrics` facade (feature `metrics` on `tenantry-sqlx`, `tenantry-tower` and
  `tenantry-actix`): pool builds, build time, evictions, live pools, free budget, `Exhausted`,
  `TenantBusy`, shared connections closed on release, and requests by outcome. No tenant labels.
- `Tenancy::update` and `TenantStore::update`: replace a stored tenant, with `Updating` (can veto)
  and `Updated` events that carry the tenant before and after. Implemented by `InMemoryStore`,
  `CachedStore` (which forgets the tenant, also as a listener) and the three sqlx stores. The
  trait method has a default that returns the new `StoreError::Unsupported`, so existing stores
  keep compiling.
- A guide chapter on the tenant type: adding, renaming and removing fields, updating tenants and
  reacting to changes, querying by a field, and writing a store over your own table.
- `tenantry::resolve::gate`: `Gate`, `Decision` and `Rejection`, the request rules every web
  integration shares.
- `tenantry-actix`: `TenancyMiddleware`, `CurrentTenant<T>` and `Db` for Actix Web.
- `tenantry-diesel`: `TenantPool` for Diesel on PostgreSQL, with schema-per-tenant and
  row-level strategies. Tenant queries run in `transaction`, which sets the tenant with a
  transaction-local `set_config`, so nothing can outlive the transaction. `build` refuses a role
  that bypasses Row-Level Security.
- `tenantry::scoped`: per-tenant names in shared stores, each with a bootstrapper and `current()`.
  `KeyPrefix` (`cache:acme:3:`) for caches, with an optional epoch read from the tenant so a
  tenant's whole keyspace can be dropped by incrementing it; `ObjectPrefix` (`tenants/acme/`)
  for object stores; `TenantDir` for the local filesystem. Relative keys and paths with `..`,
  empty segments or absolute paths are refused.
- A Security section in the README: what the library guarantees, what stays the application's
  responsibility (including how long a tenant change takes to reach every server), and how it
  is checked.
- A guide (`guide/`, mdBook), from the first request to a production checklist.
- Fuzz targets (`fuzz/`), criterion benchmarks for the core, and a weekly workflow with the
  PostgreSQL and MySQL tests, coverage and fuzzing.

### Changed

- The `store` feature of `tenantry-sqlx` no longer implies PostgreSQL; each store needs its
  engine's feature.
- `tenantry_tower::Mode` and `ConfigError` are now re-exports of `tenantry::resolve::gate::Mode`
  and `ConfigError`.
- Deleting a tenant through a store removes its domains explicitly, since SQLite enforces foreign
  keys only when the connection enables them.

## [0.1.0] - 2026-12-07

First release.

### Added

- Design document (`docs/design.md`).
- `tenantry` core crate:
  - `TenantId`, a validated identifier (`[a-z0-9][a-z0-9_-]{0,62}`) safe to embed in database
    names, cache keys and logs.
  - `Tenant` and the type-erased `AnyTenant`.
  - `TenantContext`, carried in a Tokio task-local. `current()` fails closed with `NoTenant`
    outside a tenant scope; `Tenancy::central` marks intentional tenant-less code.
  - `tenantry::spawn`, `tenantry::spawn_blocking` and `FutureExt` (`in_tenant`,
    `in_current_tenant`) to carry the context into new tasks.
  - `Tenancy` with `run`, `run_by_id`, `central`, `initialize`/`end`, `create`, `delete` and
    `dispatch`.
  - `Bootstrapper`, with reverse-order rollback when initialization fails.
  - Lifecycle events (`TenancyEvent`) and `Listener`, with an explicit error policy for blocking
    events.
  - `TenantStore` and `InMemoryStore`.
- Request resolution in the core (`tenantry::resolve`):
  - `TenantResolver`, with results carrying a `Trust` level (`Untrusted`, `Routing`, `Verified`).
  - Combinators `or` (fallback) and `must_match` (two sources must agree).
  - `Authorizer`, which decides whether a caller may act as the resolved tenant.
  - HTTP resolvers (feature `http`, on by default): `DomainResolver`, `SubdomainResolver`,
    `HeaderResolver`, `PathResolver`, and `BearerTokenResolver` with a user-supplied
    `TokenVerifier`.
  - `HostSource`, which rejects ambiguous hosts (duplicate `Host`, `Host` vs authority mismatch)
    and reads `X-Forwarded-Host` only when explicitly trusted.
- `tenantry-tower` crate:
  - `TenancyLayer`, which resolves, authorizes, initializes and runs each request as its tenant.
    It fails closed with `404`, and an unknown tenant looks the same as a forbidden one. A resolver
    that can pick the tenant from client input is refused without an authorizer.
  - `TenantBody`, which keeps streaming response bodies inside the tenant scope.
  - `CentralOnlyLayer`, which keeps central routes off tenant domains.
- `tenantry-sqlx` crate, with three isolation strategies on PostgreSQL:
  - `Isolation`, chosen once at startup: `Database(TenantPools)`, `Schema(SchemaPerTenant)` or
    `RowLevel(RowLevel)`. Application code is the same for all three.
  - `TenantPools`: one pool per tenant database under a global connection budget. Each pool
    reserves its connections before it is built, and the reservation is released only after the
    pool is closed. Idle pools are evicted in LRU order, pools in use (leased) never are, and a
    full budget of busy pools fails with `Exhausted`. Builds are single-flight and rate-limited,
    and `verify` checks the budget against the server's `max_connections`.
  - `SchemaPerTenant`: one schema per tenant, selected through `search_path`. Connections are
    reset to a nonexistent schema when they go back to the pool.
  - `RowLevel`: shared tables with a tenant column, enforced by PostgreSQL Row-Level Security.
    `rls::policy_sql` generates the policy, `rls::audit` finds unprotected tables, and roles that
    bypass RLS are refused.
  - `TenantDb`, which fails closed outside a tenant scope, with `acquire` and `begin`.
  - `transaction_pooler()` for PgBouncer-style poolers: only transactions, with `SET LOCAL`.
  - `SqlxBootstrapper`, which puts a `TenantDb` in every tenant context.
  - `Provisioner`, a listener that creates and migrates a new tenant's database or schema and
    removes it again if any step fails.
  - `PgTenantStore`: tenants as JSON in the central database, domains in their own table, and
    keyset-paginated iteration.
- `tenantry-postgres` crate: the driver-independent part of PostgreSQL tenancy. It holds
  tenant database and schema names (validation and quoting), the SQL of each isolation strategy,
  and Row-Level Security policy generation and auditing.
- `tenantry-sqlx`: shared pools (`SchemaPerTenant`, `RowLevel`) are tenant-aware. Any code using
  the pool inside a tenant scope gets that tenant's connections, and connections without a tenant
  outside one. `TenantDb::pool()` hands a tenant's pool to libraries and ORMs such as SeaORM.
- Core: `TenancyBuilder::listener_with` and `Events`, for listeners that dispatch events.
- Core: fleet runs (`tenantry::fleet`). `Tenancy::for_each_tenant` has `concurrency`, `only` and
  `continue_on_error`. It runs work inside each tenant's scope (`run`) or without initializing
  tenancy (`each`), one task per tenant, and returns a per-tenant report.
- Core: background jobs. `TenantEnvelope` carries a tenant id with a job, and `Tenancy::run_job`
  reloads the tenant and runs the job in a fresh scope. `JobError::TenantGone` marks a permanent
  failure.
- `tenantry-sqlx`: `MigrateFleet`, which migrates every tenant's database or schema and
  dispatches `Migrated`.
- `tenantry-axum` crate: the `CurrentTenant<T>` extractor (also as `Option<CurrentTenant<T>>`) and
  the `Db` extractor. Both fail closed with `404`, and wiring mistakes give `500`.
- `tenantry-test` crate: `IsolationHarness` creates throwaway tenants on any isolation strategy and
  checks application code with `assert_isolated`, `assert_fails_without_tenant` and
  `assert_no_crosstalk` (including tasks that keep a shared pool beyond their tenant scope).
- `tenantry-sqlx`: `Isolation::name` and `MigratorRef::get` are public.
- `tenantry-sqlx`: MySQL (feature `mysql`) and SQLite (feature `sqlite`), next to PostgreSQL
  (feature `postgres`, on by default). The types are generic over a sealed `Backend` trait, with
  per-engine aliases in `tenantry_sqlx::postgres`, `::mysql` and `::sqlite`; the root keeps the
  PostgreSQL names.
  - MySQL: database per tenant, and schema per tenant with `USE` on a shared pool. Connections
    without a tenant use an empty `tenantry_no_tenant` database. The shared pool clears each
    connection's prepared-statement cache when it switches database, because MySQL binds a
    prepared statement to the database it was prepared in.
  - SQLite: a database file per tenant. Files are never created on connect, creation is atomic,
    and dropping removes the WAL files.
  - No row-level mode on MySQL or SQLite: neither can enforce it in the database.
- Core: tenant database naming (`tenantry::database`: `TenantWithDatabase`, `DatabaseLocation`,
  name validation) moved from `tenantry-postgres`, which re-exports it.
- `tenantry-axum`: `Db<DB = Postgres>` extracts the `TenantDb` of any engine.
- `tenantry-test`: the harness runs on every engine (features `postgres`, `mysql`, `sqlite`).
- Example `engines`: one axum app on MySQL (database and schema per tenant) and SQLite.
- Core: optional `serde` feature for `TenantId`; deserializing validates.
- `docker-compose.yml` with PostgreSQL 17 and MySQL 8.4 for the integration tests, run
  locally (see Contributing in the README).
- Examples: `core_only`, `tower_hello`, `axum_sqlx` (one app on all three isolation strategies),
  `seaorm` (SeaORM on all three, with no ORM-specific integration), `fleet` (migrating and running code
  for every tenant), `jobs` (a queue with tenant envelopes), `isolation_tests` (the harness on
  application code), `engines` (one app on MySQL and SQLite), and `quickstart` (the README's
  code).
- CI: rustfmt, clippy, unit and SQLite tests on Linux and macOS, docs, MSRV 1.94, builds of
  every example, and the crates built with each engine feature alone.
- Core: `CachedStore`, a `TenantStore` wrapper that caches lookups for a TTL, forgets deleted
  tenants (also as a `Listener`), and never caches misses.
- Core: `JwtVerifier` (feature `jwt-jsonwebtoken`), a ready-made `TokenVerifier` for JWTs that reads
  the tenant from a claim.
- `tenantry-sqlx`: `max_connections_per_tenant(n)` on shared pools, with `Error::TenantBusy`.
- `tenantry-sqlx`: `TenantPoolsBuilder::lease_per_connection()`, so a tenant's pool is leased
  per connection or transaction instead of for the whole `TenantDb`.
- `tenantry-sqlx`: `require_attach_disabled()` for SQLite, and `sqlite::attach_is_disabled()`.
- `tenantry-sqlx`: `PgTenantStore::allow_id_reuse` and `release_id`.
- Every crate's docs.rs page shows which feature each item needs. `cargo-deny` in CI, and a
  release workflow (release-plz with `cargo-semver-checks`) that stays off until enabled.

### Security

Fixes from an independent security and performance review:

- Shared pools leave no session state to the next tenant: on PostgreSQL a connection still
  inside a transaction opened with raw SQL is closed (a later `ROLLBACK` restored the previous
  tenant's setting), and temporary tables and advisory locks are dropped; on MySQL an open
  transaction is rolled back.
- Reserved names (`public`, `mysql`, `postgres`, `template0/1`, `pg_*`, `tenantry_no_tenant`)
  are refused for tenant databases and schemas. Schema per tenant on PostgreSQL refuses to start
  if a `tenantry_no_tenant` schema exists.
- `rls::audit` also reports views without `security_invoker` owned by a role that bypasses RLS,
  materialized views, foreign tables, and permissive policies besides `tenantry_isolation`.
- RLS policies on numeric and uuid columns admit only the canonical id (`7`, not `007`).
- `TenantPoolsBuilder`'s `Debug` output no longer contains passwords.
- `SubdomainResolver`: a central domain is never a tenant, and the longest central domain wins. A
  `Host` that is an IP literal beside a domain in the request target is rejected as ambiguous.
- `PgTenantStore` doesn't reuse a deleted tenant's id (`StoreError::Retired`): a new tenant
  under an old id would see the old tenant's rows in row-level mode. Its setup SQL adds a
  `tenant_retired_ids` table.
- MySQL schema per tenant closes shared connections that set user variables. The pool's user
  needs `SELECT` on `performance_schema.user_variables_by_thread`, or `allow_user_variables()`.

### Fixed

- MySQL schema per tenant: a tenant whose database is missing no longer stalls the shared pool
  for every tenant.
- `Tenancy::create` completes or rolls back even if the caller is cancelled.
- A cancelled `drop_database` no longer leaves the tenant refused with `Draining`.
- `TenantPools`: one acquire timeout bounds a whole lease; waiters on a failing build fail
  together instead of one timeout after another; evicting a pool no longer waits for connections
  kept outside a lease.

### Performance

- Budget waiters wake when a lease ends instead of polling.
- `TenantDb::begin` on shared pools skips setting the tenant twice, and shared pools skip the
  ping before handing out a connection.
- RLS policies compute the current tenant once per query instead of once per row.

[Unreleased]: https://github.com/alexmeji/tenantry/compare/v0.2.1...HEAD
[0.2.1]: https://github.com/alexmeji/tenantry/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/alexmeji/tenantry/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/alexmeji/tenantry/releases/tag/v0.1.0
