# 03 — Keeping tenants' data apart, three ways

*2026-12-07 · Milestone 3*

## What was done

- Added the `tenantry-sqlx` crate, with the same three isolation strategies as Laravel tenancy, on
  PostgreSQL:
  - **database per tenant**: one pool per tenant database, under a global connection budget;
  - **schema per tenant**: one database, with each connection's `search_path` pointed at the
    tenant's schema;
  - **single database**: shared tables with a `tenant_id` column, enforced by Row-Level Security.
- Application code doesn't change between them. A handler asks `TenantDb::current()` for a
  connection, and that connection can only see the current tenant's data. Outside a tenant scope
  the call fails.
- Added provisioning. Creating a tenant creates its database or schema and runs its migrations.
  If any step fails, everything is removed again, so there are no half-created tenants.
- Added a central tenant store, `PgTenantStore`.
- Wrote 17 integration tests against a real PostgreSQL 17 (27 tests in the crate), which CI now
  runs. Also added the [`axum_sqlx`](../../examples/axum_sqlx.rs) example, which runs the same
  app on all three strategies and prints identical output.

## The hard decision

**How do you scope a shared table without an ORM?**

The original plan left single-database tenancy for later. Halfway through the milestone we pulled
it in, because it's how most SaaS apps start. That forced the real question.

Laravel tenancy scopes queries in Eloquent: a global scope adds `WHERE tenant_id = ?`. It works
until a query skips the ORM, such as a raw query, a `DB::` call, or a `unique` validation rule.
A Rust library has no ORM to hook into, and a filter that every developer must remember is a
filter someone eventually forgets.

So the database enforces it. Each tenant connection carries the tenant id in a session setting,
and a Row-Level Security policy on every tenant table only lets matching rows through:

- reads are filtered;
- writes for another tenant are rejected;
- inserts fill in the tenant column on their own;
- with no tenant, tables look empty and inserts fail.

RLS can be switched off without anyone noticing: superusers and `BYPASSRLS` roles ignore it. So
`RowLevel` refuses to start with such a role. `rls::audit` lists every table that has a tenant
column but no policy, and the example runs it at startup.

## What we learned

- **A connection pool is shared state.** In the shared modes the tenant is set on a pooled
  connection, so the next borrower must never inherit it. Every connection is reset when it goes
  back to the pool, and a connection whose reset fails is closed instead of reused. We tested this
  with a one-connection pool: tenants take turns on the same physical connection, and nothing
  carries over.
- **Poolers in front of PostgreSQL change the rules.** PgBouncer in transaction mode can run two
  statements of one client on different server connections. That leak is the one Laravel tenancy's v4 RLS
  docs warn about. With `transaction_pooler()`, `acquire()` fails and only transactions are
  allowed. Their setting is `SET LOCAL`, which PostgreSQL discards at commit.
- **sqlx 0.9 refuses SQL built at runtime** unless it is wrapped in `AssertSqlSafe`. That was
  annoying for an hour and then useful. `CREATE DATABASE` can't take bind parameters, so database
  names must be spliced in. Now every such place is marked, uses a validated name, and quotes it.
- **The audit caught us first.** In row-level mode, `rls::audit` failed the example on
  `tenant_domains`, the store's own table. It has a `tenant_id` column but is central data, not
  tenant data. The fix was an explicit exception list, not a weaker check.
- **We tried to break it.** We disabled the connection reset (twice, once per shared mode), let
  eviction close pools still in use, and accepted a `BYPASSRLS` role. A test failed every time.
