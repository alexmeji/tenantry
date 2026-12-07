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
- Request resolution in the core (`tenantry::resolve`):
  - `TenantResolver`, with results carrying a `Trust` level (`Untrusted`, `Routing`, `Verified`).
  - Combinators `or` (fallback) and `must_match` (two sources must agree).
  - `Authorizer`, which decides whether a caller may act as the resolved tenant.
  - HTTP resolvers (feature `http`, on by default): `DomainResolver`, `SubdomainResolver`,
    `HeaderResolver`, `PathResolver`, and `BearerTokenResolver` with a user-supplied
    `TokenVerifier`.
  - `HostSource`, which rejects ambiguous hosts (duplicate `Host`, `Host` vs authority mismatch)
    and reads `X-Forwarded-Host` only when explicitly trusted.
- `tenantry-tower` crate:
  - `TenancyLayer`, which resolves, authorizes, initializes and runs each request as its tenant.
    It fails closed with `404`, and an unknown tenant looks the same as a forbidden one. A resolver
    that can pick the tenant from client input is refused without an authorizer.
  - `TenantBody`, which keeps streaming response bodies inside the tenant scope.
  - `CentralOnlyLayer`, which keeps central routes off tenant domains.
- Examples: `core_only` and `tower_hello`.
- CI: rustfmt, clippy, tests on Linux and macOS, docs, MSRV 1.94, and the core built without
  default features.
