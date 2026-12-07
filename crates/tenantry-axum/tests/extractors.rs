//! The extractors through a real Axum router.

#![allow(clippy::unwrap_used)]

use axum::Router;
use axum::body::Body;
use axum::routing::get;
use http::{Request, StatusCode};
use http_body_util::BodyExt as _;
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_axum::{CurrentTenant, Db};
use tenantry_sqlx::{SqlxBootstrapper, TenantPools, TenantWithDatabase};
use tenantry_tower::TenancyLayer;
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

impl TenantWithDatabase for Hotel {}

/// A different tenant type, to provoke a type mismatch.
struct Airline {
    id: TenantId,
}

impl Tenant for Airline {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fn store() -> InMemoryStore<Hotel> {
    InMemoryStore::with_tenants([Hotel {
        id: "acme".parse().unwrap(),
        name: "Acme Resort".into(),
    }])
}

async fn send(app: &Router, host: &str, path: &str) -> (StatusCode, String) {
    let req = Request::builder()
        .uri(path)
        .header("host", host)
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(body.to_vec()).unwrap())
}

async fn name(hotel: CurrentTenant<Hotel>) -> String {
    hotel.name.clone()
}

async fn maybe(hotel: Option<CurrentTenant<Hotel>>) -> String {
    hotel.map_or_else(|| "central".to_owned(), |h| h.name.clone())
}

async fn airline(_: CurrentTenant<Airline>) -> &'static str {
    "unreachable"
}

async fn db(Db(db): Db) -> String {
    db.tenant_id().to_string()
}

fn app(tenancy: Tenancy<InMemoryStore<Hotel>>, optional: bool) -> Router {
    let resolver = SubdomainResolver::new(tenancy.store().clone(), ["example.test"]);
    let layer = if optional {
        TenancyLayer::builder(tenancy, resolver)
            .optional()
            .build()
            .unwrap()
    } else {
        TenancyLayer::new(tenancy, resolver)
    };
    Router::new()
        .route("/name", get(name))
        .route("/maybe", get(maybe))
        .route("/airline", get(airline))
        .route("/db", get(db))
        .layer(layer)
}

#[tokio::test]
async fn current_tenant_and_rejections() {
    let app = app(Tenancy::builder(store()).build(), false);
    assert_eq!(
        send(&app, "acme.example.test", "/name").await,
        (StatusCode::OK, "Acme Resort".into())
    );
    // Wrong tenant type: an application bug, reported as a bare 500.
    assert_eq!(
        send(&app, "acme.example.test", "/airline").await,
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal server error".into()
        )
    );
    // No Db without a SqlxBootstrapper.
    assert_eq!(
        send(&app, "acme.example.test", "/db").await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
}

#[tokio::test]
async fn without_a_layer_the_extractor_fails_closed() {
    let app = Router::new().route("/name", get(name));
    assert_eq!(
        send(&app, "acme.example.test", "/name").await,
        (StatusCode::NOT_FOUND, "not found".into())
    );
}

#[tokio::test]
async fn optional_tenant() {
    let app = app(Tenancy::builder(store()).build(), true);
    assert_eq!(
        send(&app, "acme.example.test", "/maybe").await.1,
        "Acme Resort"
    );
    assert_eq!(send(&app, "example.test", "/maybe").await.1, "central");
    // A route that requires a tenant still rejects tenant-less requests in optional mode.
    assert_eq!(
        send(&app, "example.test", "/name").await.0,
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn db_extractor() {
    // Building pools opens no connection, so this test needs no database.
    let pools = TenantPools::builder()
        .admin_url("postgres://unused@localhost/postgres")
        .build()
        .unwrap();
    let tenancy = Tenancy::builder(store())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(pools))
        .build();
    let app = app(tenancy, false);
    assert_eq!(
        send(&app, "acme.example.test", "/db").await,
        (StatusCode::OK, "acme".into())
    );
}
