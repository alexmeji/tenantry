# 08 — Closing the documented limits

*2026-12-07 · Before the first release*

## What was done

Journal 07 ended with five limits that were documented rather than fixed. This round closed all
five, prepared the crates for crates.io, and added the JWT verifier the design had deferred. As
before, every change has a test that fails without it.

- **Active tenants.** `TenantPools::lease_per_connection()` leases a tenant's pool for each
  connection or transaction instead of for the whole `TenantDb`. The ceiling of 20 tenants
  becomes 20 tenants *running queries* at once.
- **Noisy neighbours.** `max_connections_per_tenant(n)` on shared pools. A tenant past its share
  waits, then gets `TenantBusy`; the others keep their connections.
- **MySQL user variables.** A shared connection that set any is closed on release.
- **SQLite `ATTACH`.** `require_attach_disabled()` refuses to start unless SQLite was built
  without it.
- **Resolution cost.** `CachedStore` caches tenant lookups for a TTL.
- **Reused ids.** `PgTenantStore` retires the id of a deleted tenant, so a new row-level tenant
  can't inherit old rows.
- **Tokens.** `JwtVerifier` (feature `jwt-jsonwebtoken`).
- **Release tooling.** docs.rs metadata that marks feature-gated items, `cargo-deny` in CI, and a
  release-plz workflow with `cargo-semver-checks`, off until a maintainer enables it.

## The hard decision

**Where to enforce a limit when the obvious place can't hold it.**

Two of the five had an obvious place that turned out not to work.

The per-tenant cap belongs in the pool's hooks: they already run in the acquiring task, inside
the tenant's scope, so they could wait for one of the tenant's slots. But a slot must be freed
when *that* connection comes back, and sqlx gives no way to attach anything to a connection.
Freeing it in `after_release` would mean guessing which tenant the connection had. So the cap is
enforced in `TenantDb::acquire` and `begin`, where the connection and its permit can travel
together in one value. The price: code that uses the bare pool, as ORMs do, isn't counted. That
is documented on the method.

SQLite has a run-time switch for `ATTACH` (`sqlite3_limit`), and an authorizer that could refuse
it. sqlx exposes neither without a raw handle, and the crates forbid `unsafe`. SQLite can also be
compiled without `ATTACH`, though, and sqlx builds it from source and honours
`LIBSQLITE3_FLAGS`. So the library doesn't switch `ATTACH` off; it checks that it is off, and
refuses to start otherwise. A deployment that forgets the flag fails at startup, not in an
incident review. CI runs the SQLite tests on both builds.

## The surprise

The MySQL fix couldn't be invisible, and that turned out to be right.

MySQL has no statement to clear user variables, and sqlx doesn't expose the protocol command
that resets a session. What MySQL does have is `performance_schema.user_variables_by_thread`.
Counting the session's variables in the round trip that already resets the connection costs
nothing extra, and a connection with any is closed. Setting a variable to `NULL` doesn't remove
it, so the check is conservative.

A probe with an ordinary user showed the catch: reading that table needs a grant
(`ERROR 1142`). Skipping the check silently would bring the leak back for exactly the
deployments that follow least-privilege advice. So `build()` tries the query and, without the
grant, fails with a message naming the grant and the opt-out. The secure path costs one `GRANT`
line, and the insecure one has to be written out.

## What we learned

- **When the obvious place can't enforce something, find where the facts meet.** The cap needed
  the connection and its permit in one value. The `ATTACH` limit needed the build, not the
  connection.
- **A check you can't run should be an error, not a skip.** Both the MySQL grant and the SQLite
  build flag fail at startup when missing.
- **A dependency's defaults can be a trap.** `jsonwebtoken` needs exactly one crypto backend and
  panics with none or both. A library can't choose for the application without breaking
  `--all-features`, so the choice, and the advice on which one, goes in the docs.
