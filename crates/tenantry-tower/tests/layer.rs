//! TenancyLayer and CentralOnlyLayer, exercised through a real Axum router.

#![allow(clippy::unwrap_used)]

use std::convert::Infallible;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::Extension;
use axum::routing::get;
use futures_util::StreamExt as _;
use http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use tenantry::resolve::ResolverExt as _;
use tenantry::resolve::http::{
    BearerTokenResolver, DomainResolver, HeaderResolver, PathResolver, SubdomainResolver,
    TokenVerifier,
};
use tenantry::resolve::{Authorizer, Trust};
use tenantry::{
    AnyTenant, BoxError, InMemoryStore, Listener, Tenancy, TenancyEvent, Tenant, TenantContext,
    TenantId,
};
use tenantry_tower::{CentralOnlyLayer, TenancyLayer};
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

fn id(s: &str) -> TenantId {
    s.parse().unwrap()
}

fn store() -> InMemoryStore<Hotel> {
    let store = InMemoryStore::with_tenants(["acme", "globex"].map(|s| Hotel { id: id(s) }));
    store.add_domain("acme-resort.test", id("acme"));
    store
}

/// Responds with the current tenant, read three ways.
async fn whoami(ctx: Option<Extension<TenantContext>>) -> String {
    let current = tenantry::current().map(|c| c.id().to_string());
    let ext = ctx.map(|Extension(c)| c.id().to_string());
    format!("{current:?} {ext:?}")
}

fn app(
    layer: TenancyLayer<
        InMemoryStore<Hotel>,
        impl tenantry::resolve::TenantResolver<http::request::Parts, Tenant = Hotel>,
    >,
) -> Router {
    Router::new()
        .route("/whoami", get(whoami))
        .route("/t/{tenant}/whoami", get(whoami))
        .route("/stream", get(stream))
        .layer(layer)
}

async fn send(app: Router, req: Request<Body>) -> (StatusCode, String) {
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

fn get_req(host: &str, path: &str) -> Request<Body> {
    Request::builder()
        .uri(path)
        .header("host", host)
        .body(Body::empty())
        .unwrap()
}

fn domain_or_subdomain() -> TenancyLayer<
    InMemoryStore<Hotel>,
    impl tenantry::resolve::TenantResolver<http::request::Parts, Tenant = Hotel>,
> {
    let store = store();
    let tenancy = Tenancy::builder(store.clone()).build();
    TenancyLayer::new(
        tenancy,
        DomainResolver::new(store.clone())
            .reserve(["example.test"])
            .or(SubdomainResolver::new(store, ["example.test"])),
    )
}

#[tokio::test]
async fn subdomain_and_custom_domain_resolve() {
    let app = app(domain_or_subdomain());

    let (status, body) = send(app.clone(), get_req("acme.example.test", "/whoami")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, r#"Ok("acme") Some("acme")"#);

    let (status, body) = send(app.clone(), get_req("ACME-Resort.test:443", "/whoami")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, r#"Ok("acme") Some("acme")"#);

    let (_, body) = send(app, get_req("globex.example.test", "/whoami")).await;
    assert_eq!(body, r#"Ok("globex") Some("globex")"#);
}

#[tokio::test]
async fn unidentified_requests_fail_closed() {
    let app = app(domain_or_subdomain());

    for (host, why) in [
        ("ghost.example.test", "unknown tenant"),
        ("example.test", "central domain on a tenant route"),
        ("www.example.test", "ignored label"),
        ("unrelated.test", "unrelated host"),
        ("a.b.example.test", "nested subdomain"),
        ("Bad_Id.example.test", "malformed host"),
        ("127.0.0.1", "ip literal"),
    ] {
        let (status, _) = send(app.clone(), get_req(host, "/whoami")).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{why}");
    }

    let dup = Request::builder()
        .uri("/whoami")
        .header("host", "acme.example.test")
        .header("host", "globex.example.test")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        send(app.clone(), dup).await.0,
        StatusCode::NOT_FOUND,
        "duplicate host"
    );

    let conflict = Request::builder()
        .uri("http://globex.example.test/whoami")
        .header("host", "acme.example.test")
        .body(Body::empty())
        .unwrap();
    assert_eq!(
        send(app, conflict).await.0,
        StatusCode::NOT_FOUND,
        "host vs authority"
    );
}

#[tokio::test]
async fn optional_mode_passes_through_without_a_tenant() {
    let store = store();
    let layer = TenancyLayer::builder(
        Tenancy::builder(store.clone()).build(),
        SubdomainResolver::new(store, ["example.test"]),
    )
    .optional()
    .build()
    .unwrap();
    let app = app(layer);

    let (status, body) = send(app.clone(), get_req("example.test", "/whoami")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "Err(NoTenant) None");

    // An identifier that is present but wrong still fails.
    assert_eq!(
        send(app, get_req("ghost.example.test", "/whoami")).await.0,
        StatusCode::NOT_FOUND
    );
}

/// Allows a caller to act as a tenant only if `x-user-tenants` lists it.
struct HeaderListAuthorizer;

impl Authorizer<http::request::Parts> for HeaderListAuthorizer {
    async fn authorize(
        &self,
        req: &http::request::Parts,
        tenant: &dyn AnyTenant,
        _trust: Trust,
    ) -> Result<(), BoxError> {
        let allowed = req
            .headers
            .get("x-user-tenants")
            .and_then(|v| v.to_str().ok())
            .is_some_and(|list| list.split(',').any(|t| t == tenant.tenant_id().as_str()));
        if allowed {
            Ok(())
        } else {
            Err("not a member".into())
        }
    }
}

#[tokio::test]
async fn untrusted_resolvers_require_an_authorizer() {
    let store = store();
    let tenancy = Tenancy::builder(store.clone()).build();

    let err = TenancyLayer::builder(
        tenancy.clone(),
        HeaderResolver::new(store.clone(), "x-tenant"),
    )
    .build()
    .unwrap_err();
    assert!(err.to_string().contains("authorizer"));

    // Mixed chains are checked too: one untrusted link is enough.
    let mixed = SubdomainResolver::new(store.clone(), ["example.test"])
        .or(HeaderResolver::new(store.clone(), "x-tenant"));
    assert!(
        TenancyLayer::builder(tenancy.clone(), mixed)
            .build()
            .is_err()
    );

    // Explicit opt-out works.
    assert!(
        TenancyLayer::builder(tenancy, HeaderResolver::new(store, "x-tenant"))
            .allow_untrusted_resolution()
            .build()
            .is_ok()
    );
}

#[tokio::test]
#[should_panic(expected = "authorizer")]
async fn new_panics_on_untrusted_without_authorizer() {
    let store = store();
    let _ = TenancyLayer::new(
        Tenancy::builder(store.clone()).build(),
        HeaderResolver::new(store, "x-tenant"),
    );
}

#[tokio::test]
async fn header_resolver_with_authorizer() {
    let store = store();
    let layer = TenancyLayer::builder(
        Tenancy::builder(store.clone()).build(),
        HeaderResolver::new(store, "x-tenant"),
    )
    .authorizer(HeaderListAuthorizer)
    .build()
    .unwrap();
    let app = app(layer);

    let req = |tenant: &str, member_of: &str| {
        Request::builder()
            .uri("/whoami")
            .header("x-tenant", tenant)
            .header("x-user-tenants", member_of)
            .body(Body::empty())
            .unwrap()
    };

    let (status, body) = send(app.clone(), req("acme", "acme,globex")).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::OK, r#"Ok("acme") Some("acme")"#)
    );

    // Denied looks exactly like unknown.
    let denied = send(app.clone(), req("globex", "acme")).await;
    let unknown = send(app.clone(), req("ghost", "acme,ghost")).await;
    assert_eq!(denied, unknown);
    assert_eq!(denied.0, StatusCode::NOT_FOUND);

    // No header at all: Required mode rejects.
    let none = Request::builder()
        .uri("/whoami")
        .body(Body::empty())
        .unwrap();
    assert_eq!(send(app, none).await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn path_resolver() {
    let store = store();
    let layer = TenancyLayer::builder(
        Tenancy::builder(store.clone()).build(),
        PathResolver::new(store, "/t/{tenant}"),
    )
    .allow_untrusted_resolution()
    .build()
    .unwrap();
    let app = app(layer);

    let (status, body) = send(app.clone(), get_req("x.test", "/t/globex/whoami")).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::OK, r#"Ok("globex") Some("globex")"#)
    );

    assert_eq!(
        send(app.clone(), get_req("x.test", "/t/ghost/whoami"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(app, get_req("x.test", "/t/ac%6De/whoami")).await.0,
        StatusCode::NOT_FOUND
    );
}

/// Accepts tokens of the form `valid:<tenant>`; anything else fails verification.
struct FakeJwt;

impl TokenVerifier for FakeJwt {
    async fn tenant_of(&self, token: &str) -> Result<Option<TenantId>, BoxError> {
        let tenant = token.strip_prefix("valid:").ok_or("bad signature")?;
        Ok(Some(tenant.parse()?))
    }
}

#[tokio::test]
async fn must_match_subdomain_and_token() {
    let store = store();
    let resolver = SubdomainResolver::new(store.clone(), ["example.test"])
        .must_match(BearerTokenResolver::new(store.clone(), FakeJwt));
    let app = app(TenancyLayer::new(Tenancy::builder(store).build(), resolver));

    let req = |host: &str, token: Option<&str>| {
        let mut b = Request::builder().uri("/whoami").header("host", host);
        if let Some(t) = token {
            b = b.header("authorization", format!("Bearer {t}"));
        }
        b.body(Body::empty()).unwrap()
    };

    assert_eq!(
        send(app.clone(), req("acme.example.test", Some("valid:acme")))
            .await
            .0,
        StatusCode::OK
    );
    // A valid token for another tenant.
    assert_eq!(
        send(app.clone(), req("acme.example.test", Some("valid:globex")))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    // No token.
    assert_eq!(
        send(app.clone(), req("acme.example.test", None)).await.0,
        StatusCode::NOT_FOUND
    );
    // A forged token.
    let res = app
        .clone()
        .oneshot(req("acme.example.test", Some("forged:acme")))
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(res.headers()["www-authenticate"], "Bearer");
}

/// Streams three chunks, each produced *after* the handler returned, reading the tenant at that
/// moment.
async fn stream() -> Body {
    let chunks = futures_util::stream::iter(0..3).then(|i| async move {
        tokio::time::sleep(Duration::from_millis(5)).await;
        let tenant = tenantry::current()
            .map(|c| c.id().to_string())
            .unwrap_or_else(|e| format!("<{e}>"));
        Ok::<_, Infallible>(Bytes::from(format!("{i}:{tenant};")))
    });
    Body::from_stream(chunks)
}

#[tokio::test]
async fn streaming_body_stays_in_the_tenant_scope() {
    let app = app(domain_or_subdomain());
    let (status, body) = send(app, get_req("globex.example.test", "/stream")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, "0:globex;1:globex;2:globex;");
}

struct Maintenance(&'static str);

impl Listener for Maintenance {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        match event {
            TenancyEvent::Initializing { tenant } if tenant.tenant_id().as_str() == self.0 => {
                Err("down for maintenance".into())
            }
            _ => Ok(()),
        }
    }
}

#[tokio::test]
async fn vetoed_initialization_is_503() {
    let store = store();
    let tenancy = Tenancy::builder(store.clone())
        .listener(Maintenance("acme"))
        .build();
    let app = app(TenancyLayer::new(
        tenancy,
        SubdomainResolver::new(store, ["example.test"]),
    ));

    assert_eq!(
        send(app.clone(), get_req("acme.example.test", "/whoami"))
            .await
            .0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    assert_eq!(
        send(app, get_req("globex.example.test", "/whoami")).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
async fn central_only_layer() {
    let app = Router::new()
        .route("/signup", get(whoami))
        .layer(CentralOnlyLayer::new(["example.test", "www.example.test"]));

    let (status, body) = send(app.clone(), get_req("Example.test:8080", "/signup")).await;
    assert_eq!(
        (status, body.as_str()),
        (StatusCode::OK, "Err(NoTenant) None")
    );
    assert_eq!(
        send(app.clone(), get_req("www.example.test", "/signup"))
            .await
            .0,
        StatusCode::OK
    );
    assert_eq!(
        send(app.clone(), get_req("acme.example.test", "/signup"))
            .await
            .0,
        StatusCode::NOT_FOUND
    );
    assert_eq!(
        send(app, get_req("evil.test", "/signup")).await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_requests_do_not_cross_talk() {
    let app = app(domain_or_subdomain());
    let mut set = tokio::task::JoinSet::new();
    for i in 0..200 {
        let app = app.clone();
        let tenant = if i % 2 == 0 { "acme" } else { "globex" };
        set.spawn(async move {
            let (status, body) =
                send(app, get_req(&format!("{tenant}.example.test"), "/stream")).await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body, format!("0:{tenant};1:{tenant};2:{tenant};"));
        });
    }
    assert_eq!(set.join_all().await.len(), 200);
}

#[cfg(feature = "metrics")]
#[test]
fn requests_are_counted_by_outcome() {
    use metrics_util::debugging::{DebugValue, DebuggingRecorder};

    let recorder = DebuggingRecorder::new();
    let snapshotter = recorder.snapshotter();
    metrics::with_local_recorder(&recorder, || {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let app = app(domain_or_subdomain());
            send(app.clone(), get_req("acme.example.test", "/whoami")).await;
            send(app.clone(), get_req("globex.example.test", "/whoami")).await;
            send(app.clone(), get_req("nobody.example.test", "/whoami")).await;
        });
    });
    let mut counts: Vec<(String, u64)> = snapshotter
        .snapshot()
        .into_vec()
        .into_iter()
        .filter(|(key, ..)| key.key().name() == "tenantry_requests_total")
        .map(|(key, _, _, value)| {
            let outcome = key.key().labels().next().unwrap().value().to_owned();
            let DebugValue::Counter(n) = value else {
                panic!("not a counter")
            };
            (outcome, n)
        })
        .collect();
    counts.sort();
    assert_eq!(
        counts,
        [("not_found".to_owned(), 1), ("tenant".to_owned(), 2)]
    );
}
