//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.
//! Tests named `sound_*` record behaviour that was probed and held.

#![allow(clippy::unwrap_used, missing_docs)]

use axum::Router;
use axum::body::Body;
use axum::routing::get;
use http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use tenantry::resolve::ResolverExt as _;
use tenantry::resolve::http::{
    BearerTokenResolver, HeaderResolver, SubdomainResolver, TokenVerifier,
};
use tenantry::resolve::{Authorizer, Trust};
use tenantry::{
    AnyTenant, BoxError, InMemoryStore, Listener, Tenancy, TenancyEvent, Tenant, TenantId,
};
use tenantry_tower::TenancyLayer;
use tower::ServiceExt as _;

#[derive(Clone, Debug)]
struct Hotel {
    id: TenantId,
}
impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fn store() -> InMemoryStore<Hotel> {
    InMemoryStore::with_tenants(["acme", "globex"].map(|s| Hotel {
        id: s.parse().unwrap(),
    }))
}

/// Accepts `token-for-{tenant}`, refuses anything else: stands for any real verifier.
struct Tokens;
impl TokenVerifier for Tokens {
    async fn tenant_of(&self, token: &str) -> Result<Option<TenantId>, BoxError> {
        match token.strip_prefix("token-for-") {
            Some(id) => Ok(Some(TenantId::new(id)?)),
            None => Err("bad signature".into()),
        }
    }
}

async fn whoami() -> String {
    tenantry::current()
        .map(|c| c.id().to_string())
        .unwrap_or_default()
}

async fn send(app: Router, headers: &[(&str, &str)]) -> (StatusCode, String, bool) {
    let mut req = Request::builder().uri("/whoami");
    for (k, v) in headers {
        req = req.header(*k, *v);
    }
    let res = app.oneshot(req.body(Body::empty()).unwrap()).await.unwrap();
    let status = res.status();
    let challenge = res.headers().contains_key("www-authenticate");
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap(), challenge)
}

/// F4. The documented defence-in-depth chain, `primary.must_match(BearerTokenResolver)`, answers
/// a request that carries ANY garbage bearer token differently for a tenant that exists (401,
/// with `WWW-Authenticate`) and one that doesn't (404). No credential is needed to tell them
/// apart, which the uniform 404 is meant to prevent. With a header as the primary resolver the
/// tenant list is not public through DNS either.
#[tokio::test]
async fn f4_must_match_with_a_bearer_token_does_not_reveal_which_tenants_exist() {
    let store = store();
    let tenancy = Tenancy::builder(store.clone()).build();
    // Trust is Verified (both must agree), so no authorizer is required.
    let layer = TenancyLayer::new(
        tenancy,
        HeaderResolver::new(store.clone(), "x-tenant")
            .must_match(BearerTokenResolver::new(store, Tokens)),
    );
    let app = Router::new().route("/whoami", get(whoami)).layer(layer);

    // Sanity: the chain itself is sound.
    let own = send(
        app.clone(),
        &[
            ("x-tenant", "acme"),
            ("authorization", "Bearer token-for-acme"),
        ],
    )
    .await;
    assert_eq!((own.0, own.1.as_str()), (StatusCode::OK, "acme"));
    let other = send(
        app.clone(),
        &[
            ("x-tenant", "globex"),
            ("authorization", "Bearer token-for-acme"),
        ],
    )
    .await;
    assert_eq!(other.0, StatusCode::NOT_FOUND);
    let none = send(app.clone(), &[("x-tenant", "globex")]).await;
    assert_eq!(none.0, StatusCode::NOT_FOUND);

    // The oracle: an attacker with no credentials at all.
    let exists = send(
        app.clone(),
        &[("x-tenant", "globex"), ("authorization", "Bearer x")],
    )
    .await;
    let unknown = send(
        app,
        &[("x-tenant", "nobody"), ("authorization", "Bearer x")],
    )
    .await;
    assert_eq!(
        exists, unknown,
        "an existing tenant and an unknown one are told apart without credentials"
    );
}

/// Same oracle with the subdomain as the primary resolver (the example in the `must_match` docs).
#[tokio::test]
async fn f4b_same_oracle_with_a_subdomain_primary() {
    let store = store();
    let tenancy = Tenancy::builder(store.clone()).build();
    let layer = TenancyLayer::new(
        tenancy,
        SubdomainResolver::new(store.clone(), ["api.example.test"])
            .must_match(BearerTokenResolver::new(store, Tokens)),
    );
    let app = Router::new().route("/whoami", get(whoami)).layer(layer);
    let exists = send(
        app.clone(),
        &[
            ("host", "globex.api.example.test"),
            ("authorization", "Bearer x"),
        ],
    )
    .await;
    let unknown = send(
        app,
        &[
            ("host", "nobody.api.example.test"),
            ("authorization", "Bearer x"),
        ],
    )
    .await;
    assert_eq!(exists, unknown);
}

struct Deny;
impl Authorizer<http::request::Parts> for Deny {
    async fn authorize(
        &self,
        _: &http::request::Parts,
        _: &dyn AnyTenant,
        _: Trust,
    ) -> Result<(), BoxError> {
        Err("no".into())
    }
}

struct Maintenance;
impl Listener for Maintenance {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        if event.name() == "initializing" {
            return Err("maintenance".into());
        }
        Ok(())
    }
}

/// Sound: the authorizer runs before tenancy initializes, so a caller who may not use a tenant
/// can't see its 503 (maintenance) or 500 (bootstrap failure) either.
#[tokio::test]
async fn sound_denied_callers_do_not_see_initialization_outcomes() {
    let store = store();
    let tenancy = Tenancy::builder(store.clone())
        .listener(Maintenance)
        .build();
    let layer = TenancyLayer::builder(tenancy, HeaderResolver::new(store, "x-tenant"))
        .authorizer(Deny)
        .build()
        .unwrap();
    let app = Router::new().route("/whoami", get(whoami)).layer(layer);
    let exists = send(app.clone(), &[("x-tenant", "acme")]).await;
    let unknown = send(app.clone(), &[("x-tenant", "nobody")]).await;
    let malformed = send(app.clone(), &[("x-tenant", "../acme")]).await;
    let missing = send(app, &[]).await;
    assert_eq!(
        exists,
        (StatusCode::NOT_FOUND, String::from("not found"), false)
    );
    assert_eq!(exists, unknown);
    assert_eq!(exists, malformed);
    assert_eq!(exists, missing);
}

/// F6. With the documented chain `DomainResolver.or(SubdomainResolver)`, the domain table wins
/// over the subdomain rule, and nothing (the stores' `add_domain`, the resolver) refuses a
/// "custom domain" that is another tenant's subdomain or the central domain itself. An
/// application whose "custom domain" form passes the tenant's input to `add_domain` lets tenant
/// `acme` take over `globex.example.test`.
#[tokio::test]
async fn f6_a_custom_domain_cannot_shadow_another_tenants_subdomain() {
    use tenantry::resolve::http::DomainResolver;

    let store = store();
    // What tenant `acme` typed into the "custom domain" form.
    store.add_domain("globex.example.test", "acme".parse().unwrap());
    store.add_domain("example.test", "acme".parse().unwrap());

    let tenancy = Tenancy::builder(store.clone()).build();
    let layer = TenancyLayer::builder(
        tenancy,
        DomainResolver::new(store.clone())
            .reserve(["example.test"])
            .or(SubdomainResolver::new(store, ["example.test"])),
    )
    .optional()
    .build()
    .unwrap();
    let app = Router::new().route("/whoami", get(whoami)).layer(layer);

    let victim = send(app.clone(), &[("host", "globex.example.test")]).await;
    let central = send(app, &[("host", "example.test")]).await;
    assert_eq!(
        (victim.1.as_str(), central.1.as_str()),
        ("globex", ""),
        "requests for globex's subdomain / the central domain are served as another tenant"
    );
}
