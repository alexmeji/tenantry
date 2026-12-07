# 01 — The core: context, propagation, lifecycle

*2026-12-07 · Milestone 1*

## What was done

- Set up the Cargo workspace: edition 2024, MSRV 1.94, `unsafe` forbidden, and warnings as errors
  in CI.
- Built the `tenantry` core crate:
  - A validated `TenantId`.
  - The `Tenant` trait.
  - A tenant context in a Tokio task-local.
  - `spawn` helpers that carry the context into new tasks.
  - `Tenancy`, which runs code as a tenant with bootstrappers and lifecycle events.
  - A `TenantStore` trait with an in-memory implementation.
- Wrote 36 tests, including an isolation test: 1,024 interleaved tasks across 16 tenants on a
  multi-threaded runtime, each checking its tenant at every `.await`.
- Added the [`core_only`](../../examples/core_only.rs) example and CI.

## The hard decision

**What happens when a tenant scope is cancelled.**

In async Rust, a future can be dropped halfway, for example when a client disconnects. Teardown
work (reverting bootstrappers, firing the `Ended` event) is async, and Rust has no async
destructor. The existing Rust tenancy crates pick one of two options. Some just log a warning and
skip teardown. Others don't handle cancellation at all.

We split the problem in two:

1. **What must never leak is handled by construction.** The tenant context is immutable and lives
   in the future's task-local. When the future is dropped, the context goes with it. No request
   or job can ever start "inside" a previous tenant, cancelled or not. That's the guarantee that
   matters for security, and it costs nothing at runtime.
2. **External side effects are best-effort, and documented as such.** A guard notices the drop
   and spawns the async teardown onto the runtime with `EndReason::Cancelled`. A test aborts a
   running scope and checks the teardown still happens.

Panics get the same treatment. The library catches the panic, tears tenancy down with
`EndReason::Panicked`, then re-raises it, so the panic still crashes what it should.

## What we learned

- **A test that passes on the first run proves nothing until you've seen it fail.** All 36 tests
  passed first time, which is suspicious. So we broke `tenantry::spawn` on purpose, making it
  drop the context, and checked that the isolation test caught it. It did. That check now happens
  at every milestone.
- **Rust's trait objects shape API design.** `async fn` in traits can't be used behind
  `dyn Trait`. Each implementation returns a different future type, so there's no single vtable
  signature. The public traits stay ergonomic: you write `async fn` in your `impl`. Internally,
  a small adapter boxes the future so different bootstrappers can live in one list. Users never
  see it.
- **"Blocking" events need an explicit rule.** Laravel tenancy's `TenantCreated` triggers database
  provisioning. If that fails, should the tenant exist? We made `Created` a blocking event: a
  listener failure deletes the record again. A tenant without its database is worse than no
  tenant.
