//! Framework-agnostic, fail-closed multi-tenancy for Rust services.
//!
//! `tenantry` is the core crate: tenant identity, the tenant context, its lifecycle and events.
//! It depends on no web framework and no database library. Integrations build on it:
//! per-tenant database pools, Tower middleware that resolves the tenant per request, framework
//! extractors.
//!
//! # The model
//!
//! - A [`Tenant`] is your own type. A [`TenantStore`] finds tenants.
//! - [`Tenancy`] runs code *as* a tenant: it builds a [`TenantContext`] (running every
//!   [`Bootstrapper`]), installs it for the duration of a future, and tears it down afterwards,
//!   firing [`TenancyEvent`]s along the way.
//! - Code anywhere below reads the tenant with [`current`]. Outside a tenant scope, `current`
//!   returns [`TenancyError::NoTenant`]: there is no default tenant and no fallback.
//!
//! # Propagation
//!
//! The context lives in a Tokio task-local, so it follows the future, not the thread, and two
//! concurrent tasks can never see each other's tenant. It does **not** follow
//! [`tokio::spawn`]: use [`spawn`], [`spawn_blocking`] or [`FutureExt`] to carry it into new
//! tasks.
//!
//! See `docs/design.md` in the repository for the full rationale.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod bootstrap;
mod cache;
mod context;
pub mod database;
mod error;
mod event;
pub mod fleet;
mod id;
mod job;
mod propagate;
pub mod resolve;
pub mod scoped;
mod store;
mod tenancy;
mod tenant;

pub use bootstrap::Bootstrapper;
pub use cache::CachedStore;
pub use context::{ContextBuilder, TenantContext, current, current_tenant, try_current};
pub use error::{BoxError, StoreError, TenancyError};
pub use event::{EndReason, Listener, TenancyEvent};
pub use id::{InvalidTenantId, MAX_LEN as MAX_TENANT_ID_LEN, TenantId};
pub use job::{JobError, TenantEnvelope};
pub use propagate::{FutureExt, Scoped, spawn, spawn_blocking};
pub use store::{InMemoryStore, TenantStore};
pub use tenancy::{Events, Spawner, Tenancy, TenancyBuilder};
pub use tenant::{AnyTenant, Tenant};
