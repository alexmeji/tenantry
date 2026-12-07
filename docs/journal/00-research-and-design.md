# 00 — Research and design

*2026-12-07 · Phase 0*

## What was done

- Checked the name: `tenantry` and the `tenantry-*` crate names are available on crates.io.
- Read the published source (not just the READMEs) of every Rust crate that does multi-tenancy
  today: `tenancy`, `axum-tenancy`, `laravel-tenanted`, and the tenancy modules of `rustango` and
  `ferro-rs`.
- Studied how mature multi-tenancy libraries in other ecosystems shape their developer
  experience: tenant identification, lifecycle events, isolation modes and fleet commands.
- Wrote [`docs/design.md`](../design.md): the core API, how the tenant context propagates, the pool
  strategy, the threat model and the milestone plan.

## The hard decision

**How to cap database connections when every tenant has its own database.**

The easy option is a semaphore around `acquire()`. It limits connections *in use*, but idle
connections stay open on the server, and that's what exhausts `max_connections` on a managed
Postgres. sqlx doesn't expose a "connection closed" hook we could count down from. sqlx does have a
"parent pool" that shares a semaphore, but it's `#[doc(hidden)]` internal API, and building
security-relevant guarantees on top of an undocumented API is a bad trade.

We picked a reservation budget instead. Each tenant pool reserves its maximum size from a global
budget *before* it's created, and gives it back only once its connections are actually closed. That
over-provisions a little, but the cap becomes a guarantee rather than a hope. Whether a pool can be
evicted is decided by Rust's own reference counting: if anyone still holds a clone of its `Arc`,
it's in use.

## What we learned

- **The ecosystem's gap isn't features, it's guarantees.** Every existing crate has resolvers and
  bootstrappers. None combines fail-closed database access, a hard connection budget and context
  that survives `tokio::spawn`.
- **A classic tenancy bug doesn't translate.** In frameworks where tenancy is global mutable
  state, a queue worker that never resets it runs the next job inside the previous tenant's
  context. With an immutable context scoped to a Tokio task, there is
  nothing to revert. The language removes a whole class of bugs.
- **Streaming responses are an easy place to lose the tenant.** A response body is polled *after*
  the handler returns, so outside the request's scope. None of the existing crates handles this.
