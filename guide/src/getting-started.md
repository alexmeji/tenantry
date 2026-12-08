# Getting started

The quickstart serves hotels as tenants, one PostgreSQL database each, with Axum. Start the
databases from the repository root:

```sh
docker compose up -d --wait
```

The dependencies:

```toml
[dependencies]
tenantry = "0.1"
tenantry-sqlx = "0.1"
tenantry-tower = "0.1"
tenantry-axum = "0.1"
axum = "0.8"
serde = { version = "1", features = ["derive"] }
sqlx = { version = "0.9", features = ["runtime-tokio", "postgres", "migrate", "macros"] }
tokio = { version = "1", features = ["full"] }
```

And the whole program, [`examples/quickstart.rs`](https://github.com/alexmeji/tenantry/blob/main/examples/quickstart.rs):

```rust,ignore
{{#include ../../examples/quickstart.rs}}
```

Run it with `cargo run -p tenantry-examples --bin quickstart`, then:

```console
$ curl -H 'Host: acme.localhost' localhost:3000/rooms
Acme Resort has 0 rooms
$ curl -i -H 'Host: initech.localhost' localhost:3000/rooms
HTTP/1.1 404 Not Found
```

## What happened

1. **`Hotel` is your type.** tenantry needs only its id, a `TenantId`: lowercase letters, digits,
   `_` and `-`, at most 63 bytes. The grammar is strict on purpose: the id ends up in database
   names, cache keys and logs.
2. **`PgTenantStore` stores hotels** in a central table, with their custom domains.
3. **`TenantPools` manages one pool per hotel database**, under a global connection budget.
4. **`Tenancy` ties them together.** `SqlxBootstrapper` gives every tenant scope its database
   handle; `Provisioner` creates and migrates the database when a tenant is created.
5. **`TenancyLayer` resolves each request's tenant** from its subdomain and runs the handler as
   that tenant. Handlers read it with the `CurrentTenant` and `Db` extractors.

Anything that runs inside the handler, including code that knows nothing about tenancy, can call
`tenantry::current()` to find the tenant. Outside a tenant scope, it returns `NoTenant`.
