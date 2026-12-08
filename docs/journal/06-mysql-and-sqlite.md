# 06 — MySQL and SQLite

*2026-12-07 · After milestone 5*

## What was done

- **`tenantry-sqlx` is generic over the database engine.** A sealed `Backend` trait holds what
  differs between engines; everything else (the pool cache, the connection budget, `TenantDb`,
  the shared tenant-aware pools, provisioning, fleet migrations) is written once.
- **MySQL** (feature `mysql`): database per tenant, and schema per tenant.
- **SQLite** (feature `sqlite`): a database file per tenant.
- **Same names on every engine.** `tenantry_sqlx::mysql::TenantDb`,
  `tenantry_sqlx::sqlite::TenantPools`, and so on. The crate root keeps the PostgreSQL names, so
  no existing test or example changed.
- **`tenantry-axum` and `tenantry-test` follow:** `Db<MySql>` and `Db<Sqlite>`, and the isolation
  harness runs on every engine.
- **[`examples/engines.rs`](../../examples/engines.rs)** serves one axum app from a MySQL database
  per tenant, MySQL schemas, and SQLite files, and CI runs all three.

## The hard decision

**What each engine should *not* offer.**

The easy path was a row-level mode everywhere: a `tenant_id` column, and a `WHERE` the library
adds to queries. On MySQL and SQLite that filter is the only thing between tenants. One raw query
that forgets it, or an ORM that doesn't know about it, and a tenant reads another's rows. This
library's promise is that isolation is enforced below the application code, so row-level stays
PostgreSQL only, where Row-Level Security makes the database enforce it.

Schema per tenant on SQLite was dropped for a similar reason. SQLite has no server to switch on:
"schemas" would mean `ATTACH`ing files to one connection, and every query would need the schema
name in it. A file per tenant is simpler and isolates better.

## The surprise

The first run of the MySQL schema tests failed: tenants were reading each other's databases.

MySQL resolves table names when a statement is **prepared**, against the database in use at that
moment. sqlx caches prepared statements on each connection. So a connection that ran
`SELECT name FROM rooms` for tenant A, was released, switched to tenant B with `USE`, and ran the
same query again got the cached statement, which still read **A's** table. Even
`SELECT DATABASE()` returned A.

A two-line probe in the `mysql` client confirmed it was the server's behavior, not a bug in the
hooks. The fix clears the connection's statement cache whenever it switches database. Inside one
tenant scope, the cache keeps working.

Two checks show the fix is load-bearing. With the line removed, the MySQL test fails, and so does
the isolation harness, which knows nothing about this bug:

```text
ISOLATION LEAK: tenant `iso608d4878_2` saw a write made by tenant `iso608d4878_0`
```

PostgreSQL isn't affected: it re-plans a cached statement when the `search_path` changes.

## What we learned

- **An isolation mechanism has to be checked at every layer it passes through.** `USE` was
  correct, and so were the hooks. The leak came from a cache one layer below, in the driver.
- **The harness earned its keep.** It was written for application code. Here it caught a library
  bug that no one wrote a test for in advance.
- **Default type parameters don't help inference.** `TenantDb<DB = Postgres>` would still make
  `TenantDb::current()` ambiguous, because a default only applies where a type is written out, not
  inferred. So each engine gets type aliases, as sqlx does with `PgPool`.
- **SQLite paths must be compared canonically.** The connection check compares SQLite's own view
  of the open file with the expected path. On macOS the temporary directory sits behind a symlink,
  so the directory is canonicalized once, at startup.
