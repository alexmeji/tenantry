# Choosing a strategy

The application code is the same for all three strategies: the choice is one line at startup.

| Strategy | A tenant's data lives in | Kept apart by | Good for |
|---|---|---|---|
| Database per tenant | its own database | separate pools under a global budget | strong isolation, per-tenant backups and restores, few hundred to few thousand tenants |
| Schema per tenant | its own schema in a shared database | the `search_path` set on each connection | many tenants with the same tables, one database to operate |
| Row-level | shared tables with a tenant column | PostgreSQL Row-Level Security | very many small tenants, cross-tenant reporting |

## Engines

| | PostgreSQL | MySQL | SQLite |
|---|---|---|---|
| Database per tenant | yes | yes | yes: a file per tenant |
| Schema per tenant | yes | yes (`USE`, a database per tenant on one shared pool) | — |
| Row-level | yes | — | — |

Row-level isolation is PostgreSQL only: MySQL and SQLite can't enforce it in the database, and a
filter every query has to remember isn't isolation.

## What each strategy asks of you

- **Database per tenant.** By default a tenant's pool is leased for the whole request, so about
  `global_max_connections / per_tenant_max_connections` tenants can have requests in flight at
  once (20 with the defaults). `lease_per_connection()` leases per query instead. Call
  `TenantPools::verify(replicas)` at startup to check the budget against the server's
  `max_connections`.
- **Schema per tenant.** Connections that serve no tenant point at `tenantry_no_tenant`, a schema
  that never exists, so an unqualified table name fails instead of reaching `public`. On MySQL,
  the pool's user needs `GRANT SELECT ON performance_schema.user_variables_by_thread`: a connection
  that set user variables is closed instead of reused.
- **Row-level.** The pool refuses to start with a role that bypasses RLS (a superuser, or
  `BYPASSRLS`). Create policies with `tenantry_postgres::rls::policy_sql`, and run
  `tenantry_sqlx::rls::audit` to list tenant tables that have none. Behind PgBouncer in transaction mode, use
  `transaction_pooler()`.
- **SQLite.** A tenant's SQL could `ATTACH` another tenant's file. Build SQLite with
  `LIBSQLITE3_FLAGS="-DSQLITE_MAX_ATTACHED=0"` and call `require_attach_disabled()`, which refuses
  to start on a build that still allows it.
