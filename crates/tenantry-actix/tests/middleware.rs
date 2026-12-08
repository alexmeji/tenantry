//! The middleware and extractors in an Actix app.

#![allow(clippy::unwrap_used)]

use actix_web::http::StatusCode;
use actix_web::web::Bytes;
use actix_web::{App, HttpResponse, test, web};
use tenantry::resolve::http::{HeaderResolver, SubdomainResolver};
use tenantry::{BoxError, InMemoryStore, Listener, Tenancy, TenancyEvent, Tenant, TenantId};
use tenantry_actix::{ConfigError, CurrentTenant, TenancyMiddleware};

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

#[derive(Clone)]
struct Other {
    id: TenantId,
}

impl Tenant for Other {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fn store() -> InMemoryStore<Hotel> {
    InMemoryStore::with_tenants(["acme", "globex"].map(|s| Hotel {
        id: s.parse().unwrap(),
    }))
}

fn middleware(
    optional: bool,
) -> TenancyMiddleware<InMemoryStore<Hotel>, SubdomainResolver<InMemoryStore<Hotel>>> {
    let store = store();
    let builder = TenancyMiddleware::builder(
        Tenancy::builder(store.clone()).build(),
        SubdomainResolver::new(store, ["example.test"]),
    );
    if optional {
        builder.optional()
    } else {
        builder
    }
    .build()
    .unwrap()
}

/// The tenant, read through the extractor and the task-local.
async fn whoami(hotel: Option<CurrentTenant<Hotel>>) -> String {
    let current = tenantry::current().map(|c| c.id().to_string()).ok();
    format!("{:?} {current:?}", hotel.map(|h| h.id.to_string()))
}

/// A streaming body that reads the tenant when it is polled, after the handler returned.
async fn stream() -> HttpResponse {
    HttpResponse::Ok().streaming(futures_util::stream::once(async {
        let id = tenantry::current()
            .map(|c| c.id().to_string())
            .unwrap_or_default();
        Ok::<_, actix_web::Error>(Bytes::from(id))
    }))
}

async fn wrong_type(_other: CurrentTenant<Other>) -> &'static str {
    "unreachable"
}

async fn get(optional: bool, host: &str, path: &str) -> (StatusCode, String) {
    let app = test::init_service(
        App::new()
            .wrap(middleware(optional))
            .route("/whoami", web::get().to(whoami))
            .route("/stream", web::get().to(stream))
            .route("/wrong", web::get().to(wrong_type)),
    )
    .await;
    let req = test::TestRequest::get()
        .uri(path)
        .insert_header(("host", host))
        .to_request();
    let res = test::call_service(&app, req).await;
    let status = res.status();
    (
        status,
        String::from_utf8(test::read_body(res).await.to_vec()).unwrap(),
    )
}

#[actix_web::test]
async fn the_tenant_reaches_the_handler() {
    assert_eq!(
        get(false, "acme.example.test", "/whoami").await,
        (StatusCode::OK, r#"Some("acme") Some("acme")"#.into())
    );
    assert_eq!(
        get(false, "globex.example.test", "/whoami").await,
        (StatusCode::OK, r#"Some("globex") Some("globex")"#.into())
    );
}

#[actix_web::test]
async fn unidentified_requests_fail_closed() {
    for host in ["nobody.example.test", "example.test", "evil.test"] {
        assert_eq!(
            get(false, host, "/whoami").await,
            (StatusCode::NOT_FOUND, "not found".into()),
            "{host}"
        );
    }
}

#[actix_web::test]
async fn optional_mode_serves_without_a_tenant_but_not_unknown_ones() {
    assert_eq!(
        get(true, "example.test", "/whoami").await,
        (StatusCode::OK, "None None".into())
    );
    assert_eq!(
        get(true, "nobody.example.test", "/whoami").await.0,
        StatusCode::NOT_FOUND
    );
}

#[actix_web::test]
async fn streaming_bodies_stay_in_the_tenant_scope() {
    assert_eq!(
        get(false, "acme.example.test", "/stream").await,
        (StatusCode::OK, "acme".into())
    );
}

#[actix_web::test]
async fn the_wrong_tenant_type_is_a_server_error() {
    assert_eq!(
        get(false, "acme.example.test", "/wrong").await,
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal server error".into()
        )
    );
}

#[actix_web::test]
async fn the_extractor_without_the_middleware_is_not_found() {
    let app = test::init_service(App::new().route("/wrong", web::get().to(wrong_type))).await;
    let res = test::call_service(&app, test::TestRequest::get().uri("/wrong").to_request()).await;
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[core::prelude::v1::test]
fn a_client_chosen_tenant_needs_an_authorizer() {
    let store = store();
    let result = TenancyMiddleware::builder(
        Tenancy::builder(store.clone()).build(),
        HeaderResolver::new(store, "x-tenant"),
    )
    .build();
    assert!(matches!(result, Err(ConfigError::MissingAuthorizer)));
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

#[actix_web::test]
async fn a_vetoed_initialization_is_503() {
    let store = store();
    let tenancy = Tenancy::builder(store.clone())
        .listener(Maintenance("acme"))
        .build();
    let app = test::init_service(
        App::new()
            .wrap(TenancyMiddleware::new(
                tenancy,
                SubdomainResolver::new(store, ["example.test"]),
            ))
            .route("/whoami", web::get().to(whoami)),
    )
    .await;
    for (host, status) in [
        ("acme.example.test", StatusCode::SERVICE_UNAVAILABLE),
        ("globex.example.test", StatusCode::OK),
    ] {
        let req = test::TestRequest::get()
            .uri("/whoami")
            .insert_header(("host", host))
            .to_request();
        assert_eq!(
            test::call_service(&app, req).await.status(),
            status,
            "{host}"
        );
    }
}
