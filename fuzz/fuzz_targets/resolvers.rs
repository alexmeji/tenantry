//! The HTTP resolvers never panic, and only ever resolve a tenant that exists, through a
//! domain the store maps to it or a valid id.

#![no_main]

use arbitrary::Arbitrary;
use libfuzzer_sys::fuzz_target;
use tenantry::resolve::http::{DomainResolver, HeaderResolver, PathResolver, SubdomainResolver};
use tenantry::resolve::{ResolverExt as _, Resolution, TenantResolver};
use tenantry::{InMemoryStore, Tenant, TenantId};

#[derive(Clone, Debug)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

#[derive(Debug, Arbitrary)]
struct Request {
    uri: String,
    host: Vec<Vec<u8>>,
    tenant_header: Vec<Vec<u8>>,
}

fuzz_target!(|req: Request| {
    let mut builder = http::Request::builder().uri(req.uri.as_str());
    for value in &req.host {
        let Ok(value) = http::HeaderValue::from_bytes(value) else { return };
        builder = builder.header(http::header::HOST, value);
    }
    for value in &req.tenant_header {
        let Ok(value) = http::HeaderValue::from_bytes(value) else { return };
        builder = builder.header("x-tenant", value);
    }
    let Ok(request) = builder.body(()) else { return };
    let parts = request.into_parts().0;

    let ids = ["acme", "globex"];
    let store = InMemoryStore::with_tenants(ids.map(|s| Hotel { id: s.parse().unwrap() }));
    store.add_domain("acme-resort.test", "acme".parse().unwrap());

    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    rt.block_on(async {
        let found = [
            DomainResolver::new(store.clone())
                .or(SubdomainResolver::new(store.clone(), ["example.test"]))
                .resolve(&parts)
                .await,
            HeaderResolver::new(store.clone(), "x-tenant").resolve(&parts).await,
            PathResolver::new(store.clone(), "/t/{tenant}").resolve(&parts).await,
        ];
        for result in found {
            if let Ok(Resolution::Found(resolved)) = result {
                assert!(ids.contains(&resolved.tenant.id.as_str()));
            }
        }
    });
});
