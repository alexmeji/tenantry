# Road to 1.0

A review of the public API of every crate, made after 0.2.1. It lists what would be a breaking
change to fix after 1.0, so it can be fixed before. Every item was checked against the code.
"Breaking" says whether the fix breaks 0.2 users; breaking now is fine, that is what 0.x is for.

## 1. Versioning policy (decide first)

All crates share one workspace version, but they sit on dependencies with very different
stability. A tenantry 1.0 that exposes a pre-1.0 type must take a new major release whenever that
dependency does.

| Crate | Pre-1.0 types in its public API | Proposal |
|---|---|---|
| `tenantry` | `jsonwebtoken` 12 (feature `jwt-jsonwebtoken`) | 1.0, once `jsonwebtoken` is out of the API (2.1) |
| `tenantry-postgres` | none | 1.0; `sql` constants documented as an adapter contract |
| `tenantry-tower` | `tower-layer`/`tower-service` 0.3 (frozen for years) | 1.0; a new major with `tower-service` or `http` |
| `tenantry-actix` | sqlx 0.9 through `Db` | 1.0, once `Db` moves out (3.1) |
| `tenantry-axum` | `axum-core` 0.5, sqlx 0.9 | 0.x, one minor per axum minor |
| `tenantry-sqlx` | sqlx 0.9 everywhere (pools, connections, migrators, errors) | 0.x until sqlx 1.0, or 1.0 with "a sqlx bump is a major" |
| `tenantry-test` | through `tenantry-sqlx` | follows `tenantry-sqlx`, pinned to an exact version (3.2) |
| `tenantry-diesel` | `diesel-async` 0.10 | 0.x until diesel-async 1.0 |
| `tenantry-laravel` | `laravel-rust` 0.2, Rust 1.99 | 0.x until laravel-rust 1.0 |

Each crate gets its own `version`. Wrapping sqlx is not realistic: it is the point of the crate.

## 2. Core (`tenantry`)

### Must fix

1. **`jsonwebtoken` in the API.** `resolve/jwt.rs` re-exports it and `JwtVerifier::new` takes its
   `DecodingKey` and `Validation`. Move `JwtVerifier` to a `tenantry-jwt` crate, versioned on its
   own. `TokenVerifier` stays. *Breaking, for that feature.*
2. **Event variants can't gain fields, and anyone can forge them.** `TenancyEvent` is
   `#[non_exhaustive]`, its variants are not, and `Tenancy::dispatch` is public. Mark each variant
   `#[non_exhaustive]` and add constructors for the events integrations send
   (`TenancyEvent::database_created(id)`, `TenancyEvent::migrated(id, ..)`). *Breaking.*
3. **`Migrated { versions: &[i64] }` is sqlx's versioning.** Laravel names migrations by string and
   `tenantry-laravel` has to parse them into numbers. Use migration names (`&[&str]`). *Breaking.*
4. **`TenancyError::Listener { event: &'static str }`.** Code matches on `"initializing"`, and a
   runtime shutdown during `create` is reported as a `"created"` listener error. Add an `EventKind`
   enum (`TenancyEvent::kind()`), and a separate variant for the aborted task. *Breaking.*
5. **`Resolved { tenant, trust }` has public fields and no constructor.** Custom resolvers build it
   with a literal, so it can never gain a field. Add `#[non_exhaustive]` and `Resolved::new`.
   *Breaking.*
6. **`AnyTenant` isn't sealed,** although the docs say never to implement it. *Breaking only for
   unsupported code.*

### Should fix

7. `#[non_exhaustive]` on the struct variants of `TenancyError`, on `Decision`, and on
   `TenantEnvelope`, a wire format that will want `enqueued_at` or trace context.
8. Two public `InvalidName` types: `database::InvalidName` with a public `reason` field, and
   `scoped::InvalidName`. Make the field private with a `reason()` getter, and rename the scoped
   one (`InvalidKey`).
9. Hide what nothing outside uses: the `Spawner` alias (the builder method is generic), and
   `DynAuthorizer`, which is `#[doc(hidden)]` but still public.
10. `CachedStore::max_entries` panics if the store was cloned; use a builder.
11. Context accessors disagree: `TenantContext::tenant::<T>()` is typed, but
    `ContextBuilder::tenant()` is erased; `get` returns `Result` on one and `Option` on the other.
    `try_current()` returns an `Option`, where `try_` usually marks the fallible twin of a
    panicking function.
12. `Tenancy::initialize` and `Tenancy::end` must be paired by hand and nothing calls them.
    Return a guard, or hide them.
13. `Authorizer::authorize` receives `&dyn AnyTenant`, so every authorizer downcasts, and a failed
    downcast is a silent `Forbidden`. Take `&T`.

### Nice to have

- `HeaderResolver::new` and `PathResolver::new` panic on bad configuration; add `try_new`.
- `ForEachTenant::run` vs `each`: the names don't say that `each` skips the tenant lifecycle.
- `find_by_domain` could default to `Ok(None)`.
- `JwtVerifier` isn't `Clone`; builders lack `#[must_use]`.
- The docs of `TenancyEvent` and `TenancyError` leave `Updating` out of the blocking events.

## 3. Integrations

### Must fix

1. **`Db` in `tenantry-axum` and `tenantry-actix` ties them to sqlx and forces PostgreSQL.** Both
   default to the `sqlx` feature, pull `tenantry-sqlx` with its default features, and default the
   type parameter to `Postgres`. Move the `Db` extractors into `tenantry-sqlx` behind `axum` and
   `actix` features. *Breaking.*
2. **`tenantry-test` relies on a hidden `Backend::fingerprint`,** which `tenantry-sqlx` says may
   change in a minor release. Pin `tenantry-test` to an exact `tenantry-sqlx` version, or make the
   method a supported API.
3. **`tenantry-diesel` can wait forever for a connection.** deadpool's timeouts default to none, so
   a full pool blocks `transaction()` indefinitely. `Error::Pool(String)` also drops the source.
   **Done in tenantry-diesel 0.2.1:** `acquire_timeout` (default 5 s) and `Error::Exhausted`.
   Still open, and breaking: `Pool(String)` should keep its source.
4. **`tenantry-laravel`'s `TenantFleet::migrate(only, concurrency, continue_on_error)`** repeats
   what the core's `ForEachTenant` does, with positional arguments that can't grow. Build on
   `ForEachTenant` and return a `FleetReport`. *Breaking.*
5. **One name per concept.** *Breaking, with deprecated aliases for a release.*

   | Concept | Today | Proposal |
   |---|---|---|
   | Provisioning listener | `Provisioner` (sqlx), `TenantProvisioner` (laravel) | `Provisioner` |
   | Migrations to run | `.migrator(..)` (sqlx), `.migrations(..)` (laravel) | `.migrations(..)` |
   | Drop on delete | `deprovision_on_delete` (sqlx), `drop_storage_on_delete` (laravel) | `deprovision_on_delete` |
   | Create and drop storage | `provision`/`deprovision`, `create_storage`/`drop_storage`, `create_database`/`drop_database` | `provision`/`deprovision` when strategy-neutral, `create_*`/`drop_*` for one engine |
   | RLS bypass error | `RlsBypass` (sqlx), `RoleBypassesRls` (diesel, laravel) | `RoleBypassesRls` |
   | Connection limits | `global_max_connections`/`per_tenant_max_connections` (pools), `max_connections`/`max_connections_per_tenant` (shared), `max_size` (diesel) | `max_connections`, `max_connections_per_tenant` |
   | Extractor error | `Rejection` (axum, clashes with core's), `ExtractError` (actix) | `ExtractError` |
   | Event for new storage | `DatabaseCreated`, also sent for schemas | `StorageCreated` |

### Should fix

6. **`tenantry-sqlx` layout.** Every engine type has three paths (root, `postgres::`,
   `generic::`). PostgreSQL-only `rls` and `invalidation` live at the root, the stores live at the
   root with engine prefixes, and `SETUP_SQL` doesn't say what it sets up. Move engine-only items
   into their engine module (`postgres::rls`, `postgres::STORE_SETUP_SQL`), and decide whether the
   PostgreSQL root aliases stay.
7. **Errors.**
   - `tenantry-sqlx`: `Config(&'static str)` and `Unsupported(&'static str)` can't carry detail.
     Its struct variants aren't `#[non_exhaustive]`. `Busy` (drain timeout) and `TenantBusy`
     (per-tenant cap) are easy to confuse.
   - Store `setup` and `invalidation::install`/`listen` return `sqlx::Error` instead of the
     crate's `Error`.
   - `tenantry-laravel` doesn't chain `laravel::Error` as a source.
8. **`invalidation::listen` returns a bare `JoinHandle`,** which detaches the task when dropped,
   although the docs bind it like a guard. Return a listener that stops on drop.
9. `extra_search_path` behaves differently in each crate:
   - sqlx replaces the list and validates it in `build`;
   - laravel extends the list and returns `Result`;
   - diesel extends the list and never validates it.

   Pick one: replace, validate in `build`, and refuse it on a strategy without schemas.
10. **`tenantry-laravel`.**
    - `TenancyServiceProvider` takes the `Tenancy` twice: once inside the layer, once in
      `migrations`. Add `TenancyLayer::tenancy()` and drop the second argument.
    - `Group::Both` doesn't scale; accept several groups instead.
    - `sqlite_files` is the only plural constructor.
11. **Responses.**
    - The axum and actix extractors answer `internal server error`; the layers answer
      `internal error`.
    - Only `tenantry-laravel` maps an exhausted budget to 503.
    - sqlx's `Exhausted` and `TenantBusy` have no `IntoResponse` or `ResponseError`.
12. `tenantry-sqlx` and `tenantry-test` enable the core's `http` feature without using it.
13. `tenantry-test`: calling `tenant_type` after `configure` silently drops the `configure`
    closure, and the docs still say it is PostgreSQL-only.
14. The `metrics` feature targets `metrics` 0.25, whose global recorder is per version. Document
    the version, and freeze the metric names: dashboards depend on them.

### Nice to have

- `#[must_use]` on `TenancyLayer::new`/`builder`, `TenancyMiddleware`, `CentralOnlyLayer`,
  `Provisioner::new`, `SqlxBootstrapper::new` and `IsolationHarness::builder`.
- `tenantry-actix` has no equivalent of `CentralOnlyLayer`.
- `Mode` is re-exported from tower and actix but no signature uses it.
- `CONNECTION_PREFIX` and `TenantConnections::connection_name` overlap.
- `verify_database(bool)` is the only flag setter that takes a bool.
- `TenantDb::pool()` is async and owned; the other `pool()` methods are sync and borrowed.
- `add_domain` reports a taken domain as `AlreadyExists` with the wrong id.
- `max_connections_per_tenant(0)` panics, where the pools' builder returns an error.

## 4. From the second security review (journal 10)

Fixed in the 0.2 patches; these remain, and the opt-ins should become impossible to miss:

1. **Make the Laravel nested-run guard automatic.** Today `connections.guard()` (or a
   `TenantProvisioner`) must be registered. In 0.3, have `TenancyServiceProvider` require it, or
   give the core a `Send` "around" hook on `Tenancy::run` so the connection follows the tenant.
2. **Make `DomainResolver::reserve` hard to skip**: take the reserved domains in `new`.
3. **Remove `JwtVerifier::new`** (deprecated in 0.2.2) in favour of `try_new`.
4. Laravel, low:
   - `forget` and `drop_storage` return the budget before in-use connections close.
   - Two `TenantConnections` in one application share `tenantry#admin` and the connection names;
     add an instance id.
   - The row-level role check runs only at provider boot, not in `build`.
   - `postgres_database` and `mysql_database` don't verify the opened database, as sqlx does.
   - A failed `create` retires the id (sqlx stores).
5. Hardening:
   - A two-key advisory lock with a fixed class id.
   - The migration lock around `create_storage` and `drop_storage`.
   - Cancellation during `Tenancy::end` skips the remaining reverts.
   - A "tenant required" mode for Laravel routes without a tenant.
   - Document that `TenantEnvelope` is only as trustworthy as the queue.

## Order of work

1. Settle the versioning policy (section 1); it decides which crates must be frozen at all.
2. ~~Ship the additive diesel timeout fix (3.3) as a 0.2 patch.~~ Done: tenantry-diesel 0.2.1.
3. Do the breaking changes in one 0.3 release, with deprecated aliases for the renames.
4. Let 0.3 run in real applications for a while, then release 1.0 for the crates that can freeze.
