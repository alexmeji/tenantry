# Resolving the tenant of a request

A *resolver* looks at a request and finds its tenant, skips (the request carries no tenant
information it understands), or fails. tenantry ships resolvers for `http::request::Parts`:

| Resolver | Reads | Trust |
|---|---|---|
| `DomainResolver` | the full host, looked up in the store's domains | routing |
| `SubdomainResolver` | the first label below your domains (`acme.example.com`) | routing |
| `BearerTokenResolver` | a verified token's tenant claim (`JwtVerifier` with feature `jwt-jsonwebtoken`) | verified |
| `HeaderResolver` | a header such as `X-Tenant` | untrusted |
| `PathResolver` | a path segment (`/t/{tenant}/...`) | untrusted |

Resolvers compose: `a.or(b)` tries `b` when `a` skips, and `a.must_match(b)` requires both to
agree, for example a subdomain and a token.

## Trust and authorizers

A header or a path is chosen by the client, so anyone could name any tenant. Integrations refuse
to start with an *untrusted* resolver unless you set an `Authorizer`, which decides whether the
caller may act as the tenant it named. Opting out takes an explicit
`allow_untrusted_resolution()`, meant for a gateway that sets the header after authenticating the
caller.

Hosts are read carefully: a request with two `Host` headers, or a `Host` that disagrees with the
URI's authority, is rejected. `X-Forwarded-Host` is ignored unless you choose
`HostSource::TrustedProxy`, and then only use it behind a proxy that overwrites it.

## What clients see

Every web integration answers the same way, through one shared `Gate`:

| Situation | Response |
|---|---|
| No tenant identified (required mode), unknown tenant, malformed id, resolvers disagree, authorizer denies | `404 Not Found` |
| A bearer token fails verification | `401 Unauthorized` |
| An `Initializing` listener vetoes, for example maintenance mode | `503 Service Unavailable` |
| The store or a bootstrapper fails | `500 Internal Server Error` |

An unknown tenant and a forbidden one get the same `404`, so clients can't find out which tenants
exist. Details go to `tracing`, never to the response.

Routes shared by the central app and tenants use *optional* mode: a request that names no tenant
goes through without one, but a request naming an unknown tenant is still a `404`.

## Frameworks

- **Axum, Tonic, any Tower service:** `tenantry_tower::TenancyLayer`, plus the
  `tenantry_axum` extractors.
- **Actix Web:** `tenantry_actix::TenancyMiddleware`, with its own `CurrentTenant` and `Db`.

Both run the handler inside the tenant scope and keep streaming response bodies in it, so code
that produces a body after the handler returns still sees the tenant.
