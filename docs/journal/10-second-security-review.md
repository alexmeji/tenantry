# 10 — The second security review

*2026-12-08 · After 0.2.1*

## What was done

Journal 07 reviewed the code that existed then. Since then the project gained Actix, Diesel,
scoped prefixes, tenant updates, Laravel for Rust with provisioning, and the core's spawner, so
the whole library was reviewed again by two adversarial reviewers. One took the request path, the
other the data layer. Each finding had to come with a test that failed; every test now passes, and
the key fixes were checked by reverting them.

The data layer had three high findings, all in code written after journal 07:

- **Laravel schemas could migrate into `public`.** With `extra_search_path(["public"])`, a
  missing schema is skipped by PostgreSQL, so migrations created the tenant's tables in `public`,
  and every later tenant shared them. The same search path sent the first tenant's migration
  records to the central `public.migrations`, so later tenants "migrated" nothing. Schemas now
  migrate on a connection whose search path is only the schema, and storage that doesn't exist
  is never migrated.
- **Laravel: a nested `Tenancy::run` kept the outer tenant's connection.** See the hard decision.
- **Diesel left session state on pooled connections.** A temporary table created in one
  tenant's transaction was visible to the next tenant: `pg_temp` is searched first and has no
  row-level security. Journal 07 fixed exactly this in tenantry-sqlx; Diesel came later and
  missed it. Connections are now reset when they go back to the pool.

The request path had one high finding: a Laravel session started at one tenant was honoured at
every other, since all tenants share a session store and an `APP_KEY`. Sessions are now bound to
their tenant.

Medium findings, all fixed:

- `must_match` with a bearer token told an anonymous caller which tenants exist (`401` against
  `404`).
- A custom domain could take over another tenant's subdomain.
- PostgreSQL shared pools kept held cursors and session settings across tenants.
- MySQL kept `autocommit = 0` across tenants.
- The Laravel MySQL migration lock leaked on failure, and was too long for long tenant ids.
- A relative SQLite directory made provisioning and connections disagree on the file.

Several low findings in the core's lifecycle were fixed too: inherited scopes, a panicking or
cancelled initialization, and a spawner that drops tasks.

## The hard decision

**What to do when the framework won't let us follow the tenant.**

Inside a request for `acme`, `TenantConnectionLayer` makes `tenantry:acme` the default Laravel
connection for the whole handler. If the handler then runs `tenancy.run(globex, work)`,
tenantry's scope switches to `globex`, but Laravel's default connection doesn't: it is a
task-local that laravel-rust sets once, when the scope is entered. `work` sees `globex` as the
current tenant and reads `acme`'s database.

The clean fix is a core hook that wraps every `Tenancy::run` future, so tenantry-laravel could
switch the connection whenever the tenant switches. It doesn't fit the current API:
`Tenancy::run` accepts futures that aren't `Send`, and a type-erased wrapper would make every
`run` future lose `Send`, which every web framework needs.

So the fix makes the mismatch fail closed and gives the right way a name:

- **Refuse the wrong way.** `TenantConnections` records which tenant's connection is the default.
  A listener refuses `Initializing` for any other tenant inside it. The listener is
  `connections.guard()`, and `TenantProvisioner` applies the same check.
- **Name the right way.** `TenantConnections::run(&tenancy, tenant, work)` switches the tenant and
  the connection together, and is allowed through.

The guard is opt-in for now, because listeners are added when the `Tenancy` is built. The road to
1.0 makes it impossible to miss.

## The surprise

**The same leak, twice.**

Journal 07 found that temporary tables and advisory locks survived on shared PostgreSQL
connections, and fixed it in tenantry-sqlx. Diesel arrived later with its own pool. Its
transaction-local tenant setting was correct, and its docs said "there is no session-level state
to clean up". The setting was correct, but the claim was not: the tenant setting is only one kind
of session state.

The fix in tenantry-sqlx was also incomplete. It discarded temporary tables and locks, but not:

- cursors declared `WITH HOLD`, which survive their transaction already filled with the declaring
  tenant's rows;
- session settings such as `statement_timeout` or a custom `app.user_id`.

Both adapters now run one shared reset from tenantry-postgres. The reset closes cursors, drops
`LISTEN`s, temporary tables and sequence state, and resets settings and roles. It then sets the
no-tenant value again, because `RESET ALL` clears that too.

## What we learned

- **Fixes belong in shared code, not in the adapter that found them.** A rule that every pool
  must follow (reset session state on release) lives in tenantry-postgres now, so the next
  adapter gets it by using the constant.
- **"Fail closed" must cover how an API is misused.** Every correct Laravel example worked. The
  leak came from combining two documented APIs. When we can't make the combination work, we make
  it fail.
- **Look at what a migration can see, not only what it should touch.** The schema finding needed
  no attacker: a typo in `tenantry:migrate`, or a deploy racing a sign-up, was enough to put
  tenant tables in `public`.
- **Probe a check before relying on it.** The MySQL user-variable check read an empty table when
  the Performance Schema was off, and passed every connection. `build` now sets a variable and
  expects to see it.
