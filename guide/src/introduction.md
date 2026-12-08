# Introduction

tenantry is a multi-tenancy library for Rust services. A *tenant* is one of your customers (a
hotel, a company, a school), and tenantry keeps each one's data apart: in its own database, its
own schema, or its own rows in shared tables, enforced by the database rather than by every query
remembering a filter.

Three rules shape the whole library:

- **Fail closed.** Code that runs without a tenant gets an error, never a default database. A
  request whose tenant can't be identified gets a `404`.
- **Isolate at the connection.** A connection handed out for tenant A is bound to A: its
  database, its `search_path`, or its Row-Level Security setting. Any code that uses it, plain
  SQL or an ORM, stays inside A.
- **No global state.** The current tenant lives in a task-scoped context. It follows the request
  across `.await` points and is gone when the request ends; nothing has to be reset.

This guide walks through a service from the first request to production. The API reference is on
[docs.rs](https://docs.rs/tenantry), and the reasoning behind each decision is in the
[design document](https://github.com/alexmeji/tenantry/blob/main/docs/design.md).

## The crates

| Crate | What it does |
|---|---|
| `tenantry` | The core: tenant ids, the context, resolvers, lifecycle events, fleet runs, jobs, scoped names. No database or framework. |
| `tenantry-sqlx` | Database per tenant, schema per tenant and row-level isolation on sqlx: PostgreSQL, MySQL, SQLite. |
| `tenantry-diesel` | Schema-per-tenant and row-level pools for Diesel (diesel-async) on PostgreSQL. |
| `tenantry-postgres` | Driver-free PostgreSQL pieces: names, isolation SQL, RLS policies and their audit. |
| `tenantry-tower` | `TenancyLayer` for Axum, Tonic and any Tower service. |
| `tenantry-axum` | Extractors: `CurrentTenant<T>`, `Db`. |
| `tenantry-actix` | Middleware and extractors for Actix Web. |
| `tenantry-laravel` | Laravel for Rust: a connection per tenant, made the default for its requests, under a global budget; provisioning with Laravel migrations and `tenantry:migrate`. |
| `tenantry-test` | A harness that checks your own code for cross-tenant leaks. |
