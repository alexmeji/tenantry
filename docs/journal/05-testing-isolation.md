# 05 — Testing isolation, and getting ready for 0.1

*2026-12-07 · Milestone 5*

## What was done

- **`tenantry-test`**, the isolation harness, published as a crate so applications can test
  their own code. It creates throwaway tenants on any of the three strategies and offers three
  assertions:
  - `assert_isolated`: each tenant writes in turn, and no other tenant may see it;
  - `assert_fails_without_tenant`: without a tenant, the code must fail;
  - `assert_no_crosstalk`: hundreds of interleaved tasks check that their connections are their
    own tenant's.
- **The [`isolation_tests`](../../examples/isolation_tests.rs) example** runs the harness on
  ordinary application code, then on code that writes to a shared table, to show the leak being
  reported.
- **A README with a quickstart**: a tenant type, one handler, and the setup for database per
  tenant, in about 80 lines. The same code is [`examples/quickstart.rs`](../../examples/quickstart.rs),
  which CI compiles, so the README can't drift into code that doesn't build.
- **Version 0.1.0.** Every crate packages and verifies with `cargo package --workspace`.
- **The docs stand on their own.** Design notes and comments now explain each decision by the
  problem it solves, without comparisons to other libraries.

## The hard decision

**How do you test a test harness?**

A harness that never fails looks exactly like a harness that works. So its own tests run two
kinds of code:

- isolated code, which every assertion must accept;
- leaky code, which the assertions must reject: a write to a table every tenant shares, a
  row-level table without a policy, and a `read` that can't observe the `write`.

Then we broke the library on purpose and checked that the harness noticed. It caught a broken
`before_acquire` hook, and a `tenantry::spawn` that drops the tenant. It did **not** catch an
`after_release` hook that stops clearing the tenant. Every assertion passed, because each one
always runs inside a tenant scope, and the next tenant's hooks overwrite the stale setting.

The leak that bug causes is real, though. Code that keeps a shared pool beyond its tenant scope,
such as a background task holding a `PgPool`, would read the previous tenant's rows. So
`assert_no_crosstalk` now also runs tasks *without* a tenant on the shared pool, and requires
their connections to carry no tenant. With that check, the mutation is caught.

## What we learned

- **An assertion must be able to fail.** `assert_isolated` refuses to pass when the writer can't
  see its own write. Without that rule, a `read` that queries the wrong table would "prove"
  isolation every time.
- **Mutation testing has its own failure modes.** This milestone hit a new one. Cargo decides
  what to rebuild from file timestamps, and a mutated file written in the same instant as the
  last build was not recompiled. The tests ran against the original code and passed. The mutation
  script now checks that cargo actually recompiled the mutated crate.
- **Tests that panic leave databases behind.** Each test uses a unique prefix, so leftovers never
  collide. In CI the database is thrown away after each run. Locally, they are easy to find by
  prefix and drop.
