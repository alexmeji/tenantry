//! [Tower](https://docs.rs/tower) middleware for [`tenantry`]: resolves the tenant of each request
//! and runs the inner service as that tenant.
//!
//! Works with anything built on Tower: Axum, Tonic, Hyper services.
//!
//! - [`TenancyLayer`] for tenant routes. Fails closed: a request without an identifiable tenant
//!   gets `404 Not Found` (unless the layer is [optional](TenancyLayerBuilder::optional)).
//! - [`CentralOnlyLayer`] for central routes, so they aren't reachable on tenant domains.
//!
//! ```no_run
//! # use tenantry::{InMemoryStore, Tenant, TenantId, Tenancy};
//! # #[derive(Clone)] struct Hotel { id: TenantId }
//! # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
//! use axum::{Router, routing::get};
//! use tenantry::resolve::ResolverExt as _;
//! use tenantry::resolve::http::{DomainResolver, SubdomainResolver};
//! use tenantry_tower::{CentralOnlyLayer, TenancyLayer};
//!
//! async fn bookings() -> String {
//!     let ctx = tenantry::current().expect("inside TenancyLayer");
//!     format!("bookings of {}", ctx.id())
//! }
//!
//! let store = InMemoryStore::<Hotel>::new();
//! let tenancy = Tenancy::builder(store.clone()).build();
//! let resolver = DomainResolver::new(store.clone())
//!     .reserve(["example.com"])
//!     .or(SubdomainResolver::new(store, ["example.com"]));
//!
//! let app: Router = Router::new()
//!     .merge(Router::new().route("/bookings", get(bookings)).layer(TenancyLayer::new(tenancy, resolver)))
//!     .merge(Router::new().route("/signup", get(|| async { "sign up" })).layer(CentralOnlyLayer::new(["example.com"])));
//! ```

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod body;
mod central;
mod layer;

pub use body::TenantBody;
pub use central::{CentralOnlyLayer, CentralOnlyService};
pub use layer::{ConfigError, Mode, TenancyLayer, TenancyLayerBuilder, TenancyService};
