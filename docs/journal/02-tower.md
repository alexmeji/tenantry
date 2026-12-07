# 02 — Resolving the tenant per request

*2026-12-07 · Milestone 2*

## What was done

- Built tenant resolution into the core. It is generic over the request type, with HTTP
  resolvers behind a feature flag:
  - by custom domain;
  - by subdomain;
  - by header;
  - by path segment;
  - by a verified bearer token.
- Added composable chains: `.or()` falls back to another resolver, and `.must_match()` requires
  two sources to agree.
- Added the `tenantry-tower` crate, with two layers that work with Axum, Tonic, or anything else
  built on Tower:
  - `TenancyLayer` resolves, authorizes and initializes each request, and runs the handler as the
    tenant.
  - `CentralOnlyLayer` keeps central routes off tenant domains.
- Wrote 21 new tests through a real Axum router, and the
  [`tower_hello`](../../examples/tower_hello.rs) example.

## The hard decision

**Who is allowed to pick the tenant with a header?**

Identifying the tenant from an `X-Tenant` header or a `/t/{tenant}` path is convenient, and it is
how many APIs work. It is also how tenant-hopping bugs happen: any client can type any tenant id.
Libraries usually leave that to the application.

We made it a startup error instead. Every resolver declares how much its source can be trusted:

- **Routing:** the host matched a domain we registered.
- **Verified:** a signed token.
- **Untrusted:** raw client input.

A layer whose resolver chain can produce an untrusted result refuses to build without an
`Authorizer`, which checks that the caller belongs to the tenant. The escape hatch exists, but
you have to write `.allow_untrusted_resolution()` in your code, where a reviewer will see it.

Two related choices follow from the same thinking:

- **A denied tenant and an unknown tenant get the identical `404`,** so the API can't be used to
  probe which tenants exist.
- **`.must_match()` lets a subdomain and a token cross-check each other,** so a valid token for
  hotel A is useless on hotel B's subdomain.

## What we learned

- **A response isn't over when the handler returns.** A service's future completes when the
  *headers* are ready, and the body streams afterwards, outside the request's tenant scope. We
  wrapped the body so it re-enters the tenant scope on every chunk. Then we proved the wrapper is
  necessary: with it removed on purpose, the streaming test showed every chunk losing its tenant.
  None of the existing crates handles this.
- **The host header is attacker-controlled input.** Normalizing it means:
  - lowercase it;
  - drop the port and the trailing dot;
  - reject IP literals, duplicate `Host` headers, a `Host` that disagrees with the URI, and
    nested subdomains;
  - read proxy headers only when told to.

  Without all of that, "identify by domain" is weaker than it looks.
- **Mutation testing as a habit pays off.** Removing the authorizer call on purpose made the
  "denied" test fail, so the test really guards the property we care about.
