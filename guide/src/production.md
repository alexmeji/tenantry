# Production checklist

**Requests**

- [ ] Resolvers that read client input (headers, paths) have an `Authorizer`.
- [ ] `HostSource::TrustedProxy` only behind a proxy that overwrites `X-Forwarded-Host`.
- [ ] JWTs are verified with an issuer and an audience set.

**Databases**

- [ ] Database per tenant: `TenantPools::verify(replicas)` runs at startup, and the budget fits
      the server's `max_connections` across every replica.
- [ ] Row-level: the application's role doesn't bypass RLS (startup refuses it), and
      `tenantry_sqlx::rls::audit` reports no tenant table without a policy.
- [ ] Shared pools: `max_connections_per_tenant` keeps one tenant from taking the pool.
- [ ] MySQL schema mode: the user-variables grant is in place.
- [ ] SQLite: built without `ATTACH`, and `require_attach_disabled()` is called.

**Tenants**

- [ ] The tenant store is wrapped in `CachedStore`, with the invalidation listener on PostgreSQL.
      On MySQL and SQLite, the TTL is as short as the longest delay you accept before a
      suspended tenant stops being served everywhere.
- [ ] You have decided how to handle deleted ids (see [The tenant store](tenant-store.md)).
- [ ] Background jobs carry a `TenantEnvelope`; spawned tasks use `tenantry::spawn`.

**Shared stores**

- [ ] Cache keys, object keys and file paths come from `tenantry::scoped`, not hand-built strings.

**Verification**

- [ ] The isolation harness runs in CI against each strategy you deploy.
- [ ] Metrics are exported, with alerts on budget exhaustion and unexpected `forbidden`s.
