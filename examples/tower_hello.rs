//! Milestone 2: resolving the tenant per request with the Tower layer, in an Axum app.
//!
//! Tenants are identified by custom domain or by subdomain. A JSON API on `api.example.test`
//! additionally requires a bearer token whose tenant matches the subdomain. Central routes are
//! fenced off from tenant domains. A streaming endpoint shows the tenant staying in scope while
//! the body streams.
//!
//! The example sends requests to the app in-process (no network), and prints each response.
//!
//! Run with: `cargo run -p tenantry-examples --bin tower_hello`

// Printing is the point of an example; the workspace lint targets library code.
#![allow(clippy::print_stdout)]

use std::convert::Infallible;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::routing::get;
use futures_util::StreamExt as _;
use http::Request;
use http_body_util::BodyExt as _;
use tenantry::resolve::ResolverExt as _;
use tenantry::resolve::http::{
    BearerTokenResolver, DomainResolver, SubdomainResolver, TokenVerifier,
};
use tenantry::{BoxError, InMemoryStore, Tenancy, TenancyError, Tenant, TenantId};
use tenantry_tower::{CentralOnlyLayer, TenancyLayer};
use tower::ServiceExt as _;

#[derive(Clone)]
struct Hotel {
    id: TenantId,
    name: String,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

/// A handler that knows nothing about tenancy plumbing: it just asks for the current tenant.
async fn home() -> Result<String, String> {
    let hotel = tenantry::current_tenant::<Hotel>().map_err(|e| e.to_string())?;
    Ok(format!("Welcome to {}", hotel.name))
}

/// Streams the night audit line by line; each line is produced after the handler returned.
async fn night_audit() -> Body {
    let lines = futures_util::stream::iter(1..=3).then(|n| async move {
        tokio::time::sleep(Duration::from_millis(10)).await;
        let tenant = tenantry::current().map(|c| c.id().to_string());
        Ok::<_, Infallible>(Bytes::from(format!("[{tenant:?}] audit line {n}\n")))
    });
    Body::from_stream(lines)
}

async fn signup() -> &'static str {
    "Create your hotel account"
}

/// Stand-in for a real JWT verifier: accepts `demo-token-for-<tenant>`.
/// A real one checks the signature, expiry, audience and issuer before trusting any claim.
struct DemoVerifier;

impl TokenVerifier for DemoVerifier {
    async fn tenant_of(&self, token: &str) -> Result<Option<TenantId>, BoxError> {
        let tenant = token
            .strip_prefix("demo-token-for-")
            .ok_or("invalid token")?;
        Ok(Some(tenant.parse()?))
    }
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let store = InMemoryStore::<Hotel>::new();
    let tenancy = Tenancy::builder(store.clone()).build();
    for (id, name) in [("acme", "Acme Resort"), ("globex", "Globex Inn")] {
        tenancy
            .create(Hotel {
                id: id.parse()?,
                name: name.into(),
            })
            .await?;
    }
    store.add_domain("acme-resort.test", "acme".parse()?);

    // Web app: custom domain or subdomain.
    let web = Router::new()
        .route("/", get(home))
        .route("/audit", get(night_audit))
        .layer(TenancyLayer::new(
            tenancy.clone(),
            DomainResolver::new(store.clone())
                .reserve(["example.test"])
                .or(SubdomainResolver::new(store.clone(), ["example.test"])),
        ));

    // API: subdomain of api.example.test, and the token must be for the same tenant.
    let api = Router::new()
        .route("/api/me", get(home))
        .layer(TenancyLayer::new(
            tenancy.clone(),
            SubdomainResolver::new(store.clone(), ["api.example.test"])
                .must_match(BearerTokenResolver::new(store.clone(), DemoVerifier)),
        ));

    // Central routes: only on the central domain.
    let central = Router::new()
        .route("/signup", get(signup))
        .layer(CentralOnlyLayer::new(["example.test"]));

    let app = Router::new().merge(web).merge(api).merge(central);

    let requests: &[(&str, &str, Option<&str>)] = &[
        ("acme.example.test", "/", None),
        ("acme-resort.test", "/", None),
        ("globex.example.test", "/", None),
        ("ghost.example.test", "/", None),
        ("example.test", "/", None),
        ("globex.example.test", "/audit", None),
        (
            "acme.api.example.test",
            "/api/me",
            Some("demo-token-for-acme"),
        ),
        (
            "acme.api.example.test",
            "/api/me",
            Some("demo-token-for-globex"),
        ),
        ("acme.api.example.test", "/api/me", Some("forged")),
        ("example.test", "/signup", None),
        ("acme.example.test", "/signup", None),
    ];

    for (host, path, token) in requests {
        let mut req = Request::builder().uri(*path).header("host", *host);
        if let Some(token) = token {
            req = req.header("authorization", format!("Bearer {token}"));
        }
        let res = app.clone().oneshot(req.body(Body::empty())?).await?;
        let status = res.status();
        let body = res.into_body().collect().await?.to_bytes();
        let token = token.map(|t| format!(" (token {t})")).unwrap_or_default();
        println!(
            "GET {host}{path}{token}\n  -> {status}: {}",
            String::from_utf8_lossy(&body)
                .trim_end()
                .replace('\n', "\n     ")
        );
    }

    // Outside any request there is no tenant.
    assert!(matches!(tenantry::current(), Err(TenancyError::NoTenant)));
    Ok(())
}
