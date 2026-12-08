//! The per-request costs of the core: validating an id, resolving a host, entering a tenant.
//!
//! `cargo bench -p tenantry`. Numbers are for comparing changes on one machine, not across
//! machines.

#![allow(missing_docs, clippy::unwrap_used)]

use std::hint::black_box;
use std::time::Duration;

use criterion::{Criterion, criterion_group, criterion_main};
use tenantry::resolve::http::SubdomainResolver;
use tenantry::resolve::{Resolution, TenantResolver};
use tenantry::{CachedStore, InMemoryStore, Tenancy, Tenant, TenantId, TenantStore};

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fn store(tenants: usize) -> InMemoryStore<Hotel> {
    InMemoryStore::with_tenants((0..tenants).map(|i| Hotel {
        id: TenantId::new(format!("tenant-{i}")).unwrap(),
    }))
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

fn tenant_id(c: &mut Criterion) {
    let mut group = c.benchmark_group("tenant_id");
    group.bench_function("valid", |b| {
        b.iter(|| TenantId::new(black_box("acme-resort_2024")));
    });
    group.bench_function("invalid", |b| {
        b.iter(|| TenantId::new(black_box("Acme Resort")));
    });
    group.finish();
}

fn resolve(c: &mut Criterion) {
    let rt = runtime();
    let resolver = SubdomainResolver::new(store(10_000), ["example.com"]);
    let parts = http::Request::builder()
        .uri("/rooms")
        .header("host", "tenant-4242.example.com")
        .body(())
        .unwrap()
        .into_parts()
        .0;
    c.bench_function("resolve/subdomain", |b| {
        b.to_async(&rt).iter(|| async {
            let found = resolver.resolve(black_box(&parts)).await.unwrap();
            assert!(matches!(found, Resolution::Found(_)));
        });
    });
}

fn cached_store(c: &mut Criterion) {
    let rt = runtime();
    let cached = CachedStore::new(store(10_000), Duration::from_secs(3600));
    let id = TenantId::new("tenant-4242").unwrap();
    rt.block_on(cached.find(&id)).unwrap();
    c.bench_function("cached_store/hit", |b| {
        b.to_async(&rt)
            .iter(|| async { cached.find(black_box(&id)).await.unwrap().unwrap() });
    });
}

fn tenancy(c: &mut Criterion) {
    let rt = runtime();
    let store = store(10);
    let tenancy = Tenancy::builder(store).build();
    let hotel = Hotel {
        id: TenantId::new("tenant-1").unwrap(),
    };
    let mut group = c.benchmark_group("tenancy");
    group.bench_function("run", |b| {
        b.to_async(&rt).iter(|| async {
            tenancy
                .run(hotel.clone(), async {
                    tenantry::current().unwrap().id().as_str().len()
                })
                .await
                .unwrap()
        });
    });
    rt.block_on(tenancy.run(hotel.clone(), async {
        group.bench_function("current", |b| {
            b.iter(|| tenantry::current().unwrap());
        });
    }))
    .unwrap();
    group.finish();
}

criterion_group!(benches, tenant_id, resolve, cached_store, tenancy);
criterion_main!(benches);
