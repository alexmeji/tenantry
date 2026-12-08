//! Object keys and tenant paths never leave the tenant's prefix, whatever the relative input.

#![no_main]

use std::path::{Component, Path};

use libfuzzer_sys::fuzz_target;
use tenantry::scoped::{ObjectPrefix, TenantDir};
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fuzz_target!(|relative: &str| {
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(ObjectPrefix::bootstrapper("tenants").unwrap())
        .bootstrapper(TenantDir::bootstrapper("/srv/data"))
        .build();
    let hotel = Hotel { id: "acme".parse().unwrap() };
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    rt.block_on(tenancy.run(hotel, async {
        if let Ok(key) = ObjectPrefix::current().unwrap().key(relative) {
            let rest = key.strip_prefix("tenants/acme/").unwrap();
            assert!(!rest.split('/').any(|s| s.is_empty() || s == "." || s == ".."), "{key:?}");
        }
        if let Ok(path) = TenantDir::current().unwrap().path(relative) {
            assert!(path.starts_with("/srv/data/acme"), "{path:?}");
            assert!(path != Path::new("/srv/data/acme"), "{path:?}");
            assert!(!path.components().any(|c| c == Component::ParentDir), "{path:?}");
        }
    }))
    .unwrap();
});
