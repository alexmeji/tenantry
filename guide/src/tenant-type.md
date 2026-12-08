# Your tenant type

tenantry has no tenant model of its own. Your tenant is your struct, and the library only asks
for its id:

```rust,ignore
#[derive(Clone, Serialize, Deserialize)]
struct Hotel {
    id: TenantId,
    name: String,
    plan: Plan,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}
```

The stores in `tenantry-sqlx` keep it as JSON in the `data` column of their `tenants` table, so
the shape of your struct is the shape of your tenant.

## Adding a field

Add it to the struct. Tenants stored before the change don't have it, so give it a default or
make it optional; no migration is needed:

```rust,ignore
#[derive(Clone, Serialize, Deserialize)]
struct Hotel {
    id: TenantId,
    name: String,
    #[serde(default)]                       // older tenants get Plan::default()
    plan: Plan,
    trial_ends_at: Option<DateTime<Utc>>,   // older tenants get None
    #[serde(default)]
    cache_epoch: u64,
}
```

Other changes follow serde's rules:

- **Rename a field:** `#[serde(alias = "old_name")]` reads both names; tenants are rewritten
  with the new one the next time they're updated.
- **Remove a field:** delete it from the struct. Unknown fields are ignored when reading, unless
  you opted into `#[serde(deny_unknown_fields)]`.
- **Change a type:** add a new field with the new type and migrate the values, or write a
  custom `Deserialize` that accepts both.

A stored tenant that no longer deserializes is a store error, not a silent default: a typo in a
migration surfaces at the first lookup, not as a tenant with missing settings.

## Changing a tenant

```rust,ignore
let mut hotel = tenancy.store().find(&id).await?.ok_or(TenancyError::NotFound)?;
hotel.plan = Plan::Pro;
tenancy.update(hotel).await?;
```

`Tenancy::update` fires `Updating`, which a listener can veto (to validate the change), stores
the tenant, then fires `Updated`. Both events carry the tenant before and after, so a listener
can react to what changed:

```rust,ignore
impl Listener for PlanChanges {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        if let TenancyEvent::Updated { previous, tenant } = event {
            let (before, after) = (
                previous.downcast_ref::<Hotel>().unwrap(),
                tenant.downcast_ref::<Hotel>().unwrap(),
            );
            if before.plan != after.plan {
                // bill the difference, send an email...
            }
        }
        Ok(())
    }
}
```

The id can't change: it names the tenant's database, schema or rows. Domains are kept.

Requests already running keep the tenant they started with; new ones see the update. A
`CachedStore` forgets an updated tenant at once in its own process, and on PostgreSQL the
invalidation listener tells the others.

## Querying by a field

The stores look tenants up by id and by domain. To find tenants by another field, query the JSON
directly, with an index if it is frequent:

```sql
CREATE INDEX tenants_plan ON tenants ((data->>'plan'));
SELECT data FROM tenants WHERE data->>'plan' = 'pro';
```

## Your own table

If your tenants already live in a table with real columns, or you want constraints and foreign
keys on them, implement `TenantStore` over it. It asks for `find`, `find_by_domain`, `all`,
`insert`, `delete` and, to support `Tenancy::update`, `update`. Keep two rules of the shipped
stores: refuse to reuse a deleted tenant's id when you use row-level isolation (see
[The tenant store](tenant-store.md)), and page through `all` instead of loading every tenant.
