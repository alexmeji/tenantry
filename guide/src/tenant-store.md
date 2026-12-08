# The tenant store

A `TenantStore` finds tenants by id and by domain. `PgTenantStore`, `MySqlTenantStore` and
`SqliteTenantStore` keep them in a central table, with your tenant type serialized as JSON, and
their custom domains in a second table. `InMemoryStore` is for tests and fixed tenant lists.

## Caching

Resolving a tenant on every request means a query on every request. `CachedStore` wraps any
store and keeps tenants for a TTL:

```rust,ignore
let store = CachedStore::new(PgTenantStore::<Hotel>::new(central.clone()), Duration::from_secs(300));
```

A tenant deleted through the cache is forgotten at once in that process. Other processes would
keep it until the TTL expires, so on PostgreSQL install the invalidation triggers and listen:

```rust,ignore
tenantry_sqlx::invalidation::install(&central).await?;          // once, or in a migration
let _listener = tenantry_sqlx::invalidation::listen(&central, store.clone()).await?;
```

Every change to the tenant or domain tables, through the store or plain SQL, then reaches every
process's cache. If the listening connection drops, the cache is cleared, since notifications may
have been lost.

## Deleted ids stay retired

When a tenant is deleted, the stores keep its id in a `tenant_retired_ids` table and refuse to
create a new tenant with it (`StoreError::Retired`). The reason is row-level isolation: rows keyed
by the old id, in tables the deletion didn't reach, would belong to whoever takes the id next.

This has a product consequence: if a customer leaves and comes back, or someone wants a name
that was used before, creating the tenant fails. Choose how to handle it:

- **Release the id after its data is gone:** `store.release_id(&id)` once you have removed
  everything keyed by it.
- **Turn the rule off:** `allow_id_reuse()`, when deleting a tenant deletes everything keyed by
  its id. That is the case with database or schema per tenant and `deprovision_on_delete()`, and no
  other data keyed by tenant id (caches, files, analytics).
- **Keep ids opaque:** use generated ids, and keep the customer-facing name (the subdomain) as a
  domain, which can be reassigned freely.

If tenants can add custom domains, give `DomainResolver` your own domains with
`.reserve(["example.com"])`: otherwise a tenant could register another tenant's subdomain, or your
central domain, and be served on it. With a `CachedStore`, call `invalidate_domain` after adding,
moving or removing a domain.
