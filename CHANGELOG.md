# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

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
- `core_only` example.
- CI: rustfmt, clippy, tests on Linux and macOS, docs, MSRV 1.94.
