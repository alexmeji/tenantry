//! Axum extractors for [`tenantry`].
//!
//! [`TenancyLayer`](https://docs.rs/tenantry-tower) resolves the tenant and runs the handler in
//! its scope. These extractors hand the handler what it needs, typed:
//!
//! - [`CurrentTenant<T>`]: the tenant. `Option<CurrentTenant<T>>` for routes that also serve
//!   requests without a tenant (a layer in optional mode).
//! - [`Db`] (feature `sqlx`): the tenant's [`TenantDb`](tenantry_sqlx::TenantDb).
//!
//! ```no_run
//! use axum::Router;
//! use axum::routing::get;
//! use tenantry_axum::{CurrentTenant, Db};
//! # #[derive(Clone)] struct Hotel { id: tenantry::TenantId, name: String }
//! # impl tenantry::Tenant for Hotel { fn id(&self) -> &tenantry::TenantId { &self.id } }
//!
//! async fn rooms(hotel: CurrentTenant<Hotel>, Db(db): Db) -> String {
//!     // `db.acquire()`, `db.begin()` or `db.pool()` for this tenant only.
//!     format!("{} ({})", hotel.name, db.tenant_id())
//! }
//!
//! let app: Router = Router::new().route("/rooms", get(rooms)); // plus a TenancyLayer
//! ```
//!
//! Rejections fail closed and say nothing about tenants: a request without a tenant gets the same
//! `404 not found` the layer sends for an unknown tenant. Mistakes in the application's wiring
//! (wrong tenant type, missing bootstrapper) are a `500`, with the details only in the logs.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

use std::ops::Deref;
use std::sync::Arc;

use axum_core::extract::{FromRequestParts, OptionalFromRequestParts};
use axum_core::response::{IntoResponse, Response};
use http::request::Parts;
use http::{StatusCode, header};
use tenantry::{Tenant, TenantContext};

/// The current tenant, as `T`. Dereferences to `T`.
///
/// Requires the request to have been through a `TenancyLayer`.
///
/// # Rejections
///
/// - `404` if the request has no tenant;
/// - `500` if the tenant isn't a `T` (an application bug, logged).
#[derive(Debug)]
pub struct CurrentTenant<T>(pub Arc<T>);

impl<T> Clone for CurrentTenant<T> {
    fn clone(&self) -> Self {
        Self(Arc::clone(&self.0))
    }
}

impl<T> Deref for CurrentTenant<T> {
    type Target = T;

    fn deref(&self) -> &T {
        &self.0
    }
}

impl<T: Tenant, S: Sync> FromRequestParts<S> for CurrentTenant<T> {
    type Rejection = Rejection;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let ctx = context(parts).ok_or(Rejection::NoTenant)?;
        tenant(&ctx).map(Self)
    }
}

/// `Option<CurrentTenant<T>>`: `None` if the request has no tenant.
impl<T: Tenant, S: Sync> OptionalFromRequestParts<S> for CurrentTenant<T> {
    type Rejection = Rejection;

    async fn from_request_parts(
        parts: &mut Parts,
        _state: &S,
    ) -> Result<Option<Self>, Self::Rejection> {
        match context(parts) {
            Some(ctx) => tenant(&ctx).map(|t| Some(Self(t))),
            None => Ok(None),
        }
    }
}

/// The current tenant's database: `Db(db)` gives a [`TenantDb`](tenantry_sqlx::TenantDb).
///
/// PostgreSQL by default; `Db<MySql>` and `Db<Sqlite>` for the other engines (with the matching
/// `tenantry-sqlx` feature).
///
/// Requires a `TenancyLayer` and a `SqlxBootstrapper` for the same engine. No connection is
/// opened by extracting it.
///
/// # Rejections
///
/// - `404` if the request has no tenant;
/// - `500` if no `SqlxBootstrapper` for this engine is registered (an application bug, logged).
#[cfg(feature = "sqlx")]
pub struct Db<DB: tenantry_sqlx::Backend = tenantry_sqlx::Postgres>(
    pub tenantry_sqlx::generic::TenantDb<DB>,
);

#[cfg(feature = "sqlx")]
impl<DB: tenantry_sqlx::Backend> Clone for Db<DB> {
    fn clone(&self) -> Self {
        Self(self.0.clone())
    }
}

#[cfg(feature = "sqlx")]
impl<DB: tenantry_sqlx::Backend> std::fmt::Debug for Db<DB> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("Db").field(&self.0).finish()
    }
}

#[cfg(feature = "sqlx")]
impl<DB: tenantry_sqlx::Backend> Deref for Db<DB> {
    type Target = tenantry_sqlx::generic::TenantDb<DB>;

    fn deref(&self) -> &tenantry_sqlx::generic::TenantDb<DB> {
        &self.0
    }
}

#[cfg(feature = "sqlx")]
impl<S: Sync, DB: tenantry_sqlx::Backend> FromRequestParts<S> for Db<DB> {
    type Rejection = Rejection;

    async fn from_request_parts(parts: &mut Parts, _state: &S) -> Result<Self, Self::Rejection> {
        let ctx = context(parts).ok_or(Rejection::NoTenant)?;
        match ctx.get::<tenantry_sqlx::generic::TenantDb<DB>>() {
            Ok(db) => Ok(Self(db.clone())),
            Err(err) => {
                tracing::error!(error = %err, "Db extractor used without a SqlxBootstrapper for this engine");
                Err(Rejection::Misconfigured)
            }
        }
    }
}

/// Why a tenantry extractor rejected a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Rejection {
    /// The request has no tenant: `404 not found`.
    NoTenant,
    /// The application's wiring is wrong (details in the logs): `500 internal server error`.
    Misconfigured,
}

impl IntoResponse for Rejection {
    fn into_response(self) -> Response {
        let (status, body) = match self {
            Self::NoTenant => (StatusCode::NOT_FOUND, "not found"),
            Self::Misconfigured => (StatusCode::INTERNAL_SERVER_ERROR, "internal server error"),
        };
        (
            status,
            [(header::CONTENT_TYPE, "text/plain; charset=utf-8")],
            body,
        )
            .into_response()
    }
}

/// The context the `TenancyLayer` put in the request extensions.
fn context(parts: &Parts) -> Option<TenantContext> {
    let ctx = parts.extensions.get::<TenantContext>().cloned();
    if ctx.is_none() {
        tracing::debug!("no tenant context in the request (missing TenancyLayer, or no tenant)");
    }
    ctx
}

fn tenant<T: Tenant>(ctx: &TenantContext) -> Result<Arc<T>, Rejection> {
    ctx.tenant_arc::<T>().map_err(|err| {
        tracing::error!(error = %err, "CurrentTenant extractor used with the wrong tenant type");
        Rejection::Misconfigured
    })
}
