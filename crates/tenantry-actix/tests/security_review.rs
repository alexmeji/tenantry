//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.
//! Tests named `sound_*` record behaviour that was probed and held.

#![allow(clippy::unwrap_used, missing_docs)]

use actix_web::http::StatusCode;
use actix_web::{App, test, web};
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_actix::{CurrentTenant, TenancyMiddleware};

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

async fn whoami(hotel: Option<CurrentTenant<Hotel>>) -> String {
    let current = tenantry::current().map(|c| c.id().to_string()).ok();
    format!("{:?} {current:?}", hotel.map(|h| h.id.to_string()))
}

/// The copy of the request head the resolvers read keeps every `Host` header, ignores
/// `X-Forwarded-Host` (which Actix's own `connection_info()` would trust), and a request served
/// without a tenant right after a tenant request on the same service sees no tenant.
#[actix_web::test]
async fn sound_actix_host_handling_and_no_carry_over() {
    let store = InMemoryStore::with_tenants(["acme", "globex"].map(|s| Hotel {
        id: s.parse().unwrap(),
    }));
    let middleware = TenancyMiddleware::builder(
        Tenancy::builder(store.clone()).build(),
        SubdomainResolver::new(store, ["example.test"]),
    )
    .optional()
    .build()
    .unwrap();
    let app = test::init_service(
        App::new()
            .wrap(middleware)
            .route("/whoami", web::get().to(whoami)),
    )
    .await;

    let call = |headers: Vec<(&'static str, &'static str)>, uri: &'static str| {
        let mut req = test::TestRequest::get().uri(uri);
        for header in headers {
            req = req.append_header(header);
        }
        let req = req.to_request();
        let app = &app;
        async move {
            let res = test::call_service(app, req).await;
            let status = res.status();
            (
                status,
                String::from_utf8(test::read_body(res).await.to_vec()).unwrap(),
            )
        }
    };

    assert_eq!(
        call(vec![("host", "acme.example.test")], "/whoami").await,
        (StatusCode::OK, r#"Some("acme") Some("acme")"#.into())
    );
    // No tenant on the central domain, right after a tenant request.
    assert_eq!(
        call(vec![("host", "example.test")], "/whoami").await,
        (StatusCode::OK, "None None".into())
    );
    // Two Host headers.
    assert_eq!(
        call(
            vec![
                ("host", "acme.example.test"),
                ("host", "globex.example.test")
            ],
            "/whoami"
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
    // X-Forwarded-Host doesn't pick the tenant.
    assert_eq!(
        call(
            vec![
                ("host", "acme.example.test"),
                ("x-forwarded-host", "globex.example.test")
            ],
            "/whoami"
        )
        .await,
        (StatusCode::OK, r#"Some("acme") Some("acme")"#.into())
    );
    // Host against an absolute request target.
    assert_eq!(
        call(
            vec![("host", "acme.example.test")],
            "http://globex.example.test/whoami"
        )
        .await
        .0,
        StatusCode::NOT_FOUND
    );
}
