# Caches, object stores and files

A shared Redis, bucket or disk has no tenant boundary. `tenantry::scoped` builds each tenant's
names from its id, which can't contain `:` or `/`, so no tenant's prefix is the start of
another's.

| Type | Example | For |
|---|---|---|
| `KeyPrefix` | `cache:acme:3:` | Redis, Memcached, in-process caches |
| `ObjectPrefix` | `tenants/acme/` | S3 and other object stores |
| `TenantDir` | `/var/data/tenants/acme` | the local filesystem |

Register a bootstrapper, then read the prefix anywhere inside the tenant scope:

```rust,ignore
let tenancy = Tenancy::builder(store)
    .bootstrapper(KeyPrefix::bootstrapper("cache")?.epoch(|h: &Hotel| h.cache_epoch))
    .bootstrapper(ObjectPrefix::bootstrapper("tenants")?)
    .bootstrapper(TenantDir::bootstrapper("/var/data/tenants"))
    .build();

// In a handler:
let key = KeyPrefix::current()?.key("rooms:available");          // cache:acme:3:rooms:available
let object = ObjectPrefix::current()?.key("invoices/01.pdf")?;   // tenants/acme/invoices/01.pdf
let path = TenantDir::current()?.path("exports/today.csv")?;
```

`ObjectPrefix::key` and `TenantDir::path` refuse `..`, empty segments, absolute paths,
backslashes and NUL bytes, so a file name from a client can't climb into another tenant's
prefix. `TenantDir` can't see symbolic links: don't let tenants create them.

## Dropping a tenant's cache at once

Deleting all of a tenant's keys from a shared Redis means scanning the whole keyspace. With an
epoch read from the tenant, incrementing it moves the tenant to fresh keys at once, and the old
ones expire with their TTL. Keep the epoch in the tenant and bump it with `Tenancy::update`:
with `CachedStore` and the invalidation listener, every process sees the new value.
