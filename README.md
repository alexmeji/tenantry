# tenantry

Multi-tenancy for Rust services: framework-agnostic and secure by default. On PostgreSQL, tenants
get their own database, their own schema, or their own rows in shared tables (enforced by
Row-Level Security).

> **Status: pre-alpha.** The API is being built in the open and is not published yet.
> See [`docs/design.md`](docs/design.md) for the design.

## Goals

- **Fail-closed.** No resolved tenant means the operation fails. There is no "default" database
  to fall back to.
- **ORM-agnostic isolation.** Tenants are kept apart at the connection level (database,
  `search_path`, or Row-Level Security), so sqlx, SeaORM or raw SQL are isolated alike, with no
  ORM plugin.
- **Framework-agnostic core.** A Tower layer makes it work with Axum, Tonic and anything else built
  on Tower.
- **Adding tenancy shouldn't force a rewrite.** Handlers and queries stay as they are: the tenant
  comes from the request's scope, not from parameters threaded through every call.
- **Operable.** Per-tenant pools with LRU eviction under a hard global connection budget, plus
  fleet-wide migrations with bounded concurrency.

## License

Licensed under either of

- Apache License, Version 2.0 ([LICENSE-APACHE](LICENSE-APACHE) or <https://www.apache.org/licenses/LICENSE-2.0>)
- MIT license ([LICENSE-MIT](LICENSE-MIT) or <https://opensource.org/licenses/MIT>)

at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in
the work by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any
additional terms or conditions.
