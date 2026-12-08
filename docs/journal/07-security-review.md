# 07 — An independent security and performance review

*2026-12-07 · After milestone 5*

## What was done

A reviewer who hadn't written the code got the threat model and the source, not our
conclusions, and tried to break the isolation. They reproduced each finding against a real
PostgreSQL, MySQL or SQLite before reporting it. We fixed all of them, one commit each. Every fix
has a test that fails when the fix is removed.

The review found no way for the library alone to put one tenant's data in front of another. What
it found were paths that open with ordinary application code, and ways to make the service
unavailable:

- **Session state outlived the tenant on shared connections.** A temporary table created by
  tenant A was readable by tenant B on the same PostgreSQL connection: `pg_temp` comes first in
  every `search_path`, and Row-Level Security doesn't cover it. MySQL user variables leaked the
  same way.
- **A raw `BEGIN` turned a rollback into a leak.** sqlx doesn't track a transaction opened with
  raw SQL, so the reset on release ran *inside* it. When the next tenant rolled back, PostgreSQL
  undid the reset and restored the previous tenant's `search_path`.
- **A tenant named `no_tenant` with the prefix `tenantry_`** got the schema that every
  connection *without* a tenant points to.
- **A MySQL tenant with no database stalled everyone.** sqlx retries a failing `after_connect`
  until the timeout, holding a slot of the pool all tenants share.
- **Waits added up.** Five requests to an unreachable server failed after 1, 2, 3, 4 and 5
  timeouts, because each waiter retried the build in turn.
- Smaller ones: `rls::audit` passed views that read every tenant's rows, `7` and `007` were the
  same tenant on a numeric RLS column, a builder's `Debug` printed the password, and a few
  host-resolution edge cases.

## The hard decision

**What to fix, and what to document.**

Some findings come from the design rather than from a bug. The clearest one: a tenant's pool is
leased for as long as its `TenantDb` lives, usually the whole request. So only
`global / per_tenant` tenants can be active at once, 20 with the defaults. Leasing per query
would lift that ceiling, but it would also change what a `TenantDb` guarantees. Today a request
always sees the same pool, and code that holds the pool between queries keeps working.

We kept the design and fixed what made it fragile: one deadline per lease instead of one per
step, and waiters that wake when a lease ends. Then we documented the ceiling and how to size it.
The other design limits got the same treatment and are written down where users will look:
MySQL user variables, SQLite `ATTACH`, and no per-tenant cap on shared pools.

## The surprise

Our own fix had a bug, and its test caught it.

Evicted pools now close in a background task, so that code holding a connection outside its lease
can't hang everyone else. The pool's slice of the budget must be returned only after its
connections close. Otherwise the process could open more connections than the budget allows.

The first version returned it immediately. The task was an `async move` block that used
`built.pool`. Since Rust 2021, closures capture only the fields they use, and the `async` block
did the same: it moved `built.pool` into the task, and the rest of `built` (the budget
reservation) was dropped right away. The test that keeps a connection outside its lease expected
the next lease to wait. Instead it got a pool, and the test failed. The fix is one line, binding
the whole value inside the task (`let built = built;`), with a comment on why it's there.

## What we learned

- **Hooks must not fail on tenant-specific problems.** A failing pool hook isn't a clean error:
  sqlx treats it as a connection problem and retries. Any failure there that depends on the
  tenant turns into a slowdown for every tenant.
- **"Reset the tenant" is not "reset the session."** The tenant setting was always cleared, but a
  session holds more than that: temporary tables, locks, variables, and an open transaction.
- **A reviewer who starts from your conclusions finds what you found.** This one got the code
  and the threat model, and tested every claim against a running database.
- **Every fix gets a test that fails without it.** One of those tests caught a bug in the fix
  itself.
