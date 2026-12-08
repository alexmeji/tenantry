# Security policy

tenantry keeps tenants' data apart, so a bug that lets one tenant reach another tenant's data,
or lets code run without a tenant where it should fail, is a security vulnerability.

## Supported versions

Until 1.0, only the latest minor release receives fixes.

| Version | Supported |
|---|---|
| 0.2.x | yes |
| 0.1.x | no: upgrade to 0.2 (0.1.0's `PgTenantStore` could reuse a retired id under a race) |

## Reporting a vulnerability

**Don't open a public issue.** Report it privately through GitHub:
[Security → Report a vulnerability](https://github.com/alexmeji/tenantry/security/advisories/new).

Please include:

- what an attacker can do (read another tenant's data, act as another tenant, deny service...);
- the isolation strategy and database engine involved;
- the smallest code that shows it. A failing test is ideal.

We'll acknowledge the report within a few days, keep you informed while we work on a fix, and
credit you in the advisory unless you'd rather not be named. Fixed versions are published to
crates.io with a GitHub security advisory, which also reaches the RustSec database.

## Scope

In scope: the published crates (`tenantry`, `tenantry-postgres`, `tenantry-sqlx`,
`tenantry-tower`, `tenantry-axum`, `tenantry-test`) used as documented.

Known limits that are documented rather than bugs, such as code that names another tenant's
schema explicitly, are described in [`docs/design.md`](docs/design.md) (threat model, section 9).
A way around one of those protections is still worth reporting.
