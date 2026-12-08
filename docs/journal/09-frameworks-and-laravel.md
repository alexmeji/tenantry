# 09 — Frameworks, ORMs and Laravel for Rust

*2026-12-08 · From 0.1.0 to 0.2.1*

## What was done

0.1.0 shipped the core, Tower, Axum and sqlx. The next two releases took tenantry to other
frameworks and ORMs, and fixed a race found along the way.

- **0.2.0.**
  - `tenantry-actix` for Actix Web.
  - `tenantry-diesel` for Diesel on PostgreSQL: tenant queries run inside a transaction that sets
    the tenant with a transaction-local `set_config`.
  - `tenantry::resolve::gate`, which holds the request rules each web integration used to repeat.
  - `tenantry::scoped`: per-tenant prefixes for caches, object stores and disks.
  - `Tenancy::update`, with `Updating` and `Updated` events.
  - MySQL and SQLite tenant stores, and store invalidation across processes.
  - Metrics, the guide, fuzzing and benchmarks.
  - A security fix: `PgTenantStore` could reuse a retired id when a delete and an insert raced.
    Every store now inserts first and checks retirement in the same transaction.
- **`tenantry-laravel`.** For [Laravel for Rust](https://crates.io/crates/laravel-rust), a
  framework that ports Laravel's conventions to Axum and sqlx.
  - `TenantConnections` registers a Laravel connection per tenant: a database, a SQLite file, a
    PostgreSQL schema, or a Row-Level Security setting. Connections stay under a global budget,
    and the least recently used idle connection is evicted when the budget is full.
  - `TenantConnectionLayer` makes the tenant's connection the default connection for that
    tenant's requests, so models and `db::query!` need no tenant code.
  - `TenancyServiceProvider` installs the layers and refuses, at boot, a database role that
    bypasses Row-Level Security.
- **0.2.1.**
  - Provisioning for Laravel: `TenantProvisioner` creates and migrates a new tenant's storage
    with Laravel migrations.
  - `tenantry:migrate` migrates every tenant, under a lock on the database server.
  - `TenancyBuilder::spawner` in the core.

## The hard decision

**How a framework's context reaches the tasks tenantry spawns.**

Journal 07 made `Tenancy::create` finish in a task of its own once the tenant is stored, so a
cancelled request can't leave a tenant without its database. That task carries the tenant
scope, which is tenantry's own task-local. Laravel for Rust keeps the application (its
container, config and database manager) in a task-local too, and a plain `tokio::spawn` drops
it. The first provisioning test failed inside the `Created` listener: the database manager
wasn't there.

Three fixes were possible:

- **Run `Created` inline again.** This would bring back the bug that journal 07 fixed.
- **Capture Laravel's context inside tenantry-laravel.** The provisioner only runs once it is
  already inside the spawned task, so by then the context is gone.
- **Let the integration decide how tenantry spawns.** This is the one we took.

`TenancyBuilder::spawner` takes a function that starts the task. Tenantry still wraps the future
in the tenant scope before handing it over, so a spawner can't forget the scope. tenantry-laravel
passes `laravel::task::spawn`, which carries the application. Fleet runs use the same hook.

The change is generic and small. It belongs in the core because any framework with task-local
state has the same problem. The cost is one line users must not forget. The provisioner can't
detect the missing line before the first tenant is created, so the guide, the examples and the
`TenantProvisioner` docs all show it.

## The surprise

**Two collisions hid in plain names.**

The connection that checks the database role at boot was registered as `tenantry:role-check`.
`tenantry:` is the prefix of every tenant connection, so a tenant with the id `role-check` would
have shared that name. The provisioning work added an admin connection and found the problem.
Internal connections now use `#`, which a tenant id can't contain. 0.2.0 shipped with the old
name.

The second collision was between migration runs. Two application instances deploying at once
would both run `tenantry:migrate` and race on each tenant's migrations table. Each tenant now
migrates under a lock held by the server: `pg_advisory_xact_lock` on PostgreSQL, `GET_LOCK` on
MySQL. With the lock removed, the concurrent test fails on all three server setups.

## What we learned

- **A framework integration inherits the framework's task model.** Anything a library spawns
  needs a way to carry the framework's context.
- **Keep the namespaces apart by construction.** A separator that tenant ids can't contain is a
  rule the id validator enforces; a naming convention is not.
- **Match the framework's defaults, even the strict ones.** Laravel's `migrate` asks for
  `--force` in production, and an unset `APP_ENV` counts as production. `tenantry:migrate`
  behaves the same way, so the tests ask for `--force` too.
- **Version by what changed, not by habit.** Everything in this round only added API. A 0.3.0 for
  two crates would have split users between two copies of `tenantry`. 0.2.1 reaches them with
  `cargo update`.
