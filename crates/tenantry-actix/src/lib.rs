//! [Actix Web](https://actix.rs) middleware and extractors for [`tenantry`].
//!
//! [`TenancyMiddleware`] resolves the tenant of every request and runs the handler as that
//! tenant. The extractors hand the handler what it needs, typed:
//!
//! - [`CurrentTenant<T>`]: the tenant.
//! - [`Db`] (feature `sqlx`): the tenant's [`TenantDb`](tenantry_sqlx::TenantDb).
//!
//! ```no_run
//! use actix_web::{App, HttpServer, web};
//! use tenantry::Tenancy;
//! use tenantry::resolve::http::SubdomainResolver;
//! use tenantry_actix::{CurrentTenant, TenancyMiddleware};
//! # #[derive(Clone)] struct Hotel { id: tenantry::TenantId, name: String }
//! # impl tenantry::Tenant for Hotel { fn id(&self) -> &tenantry::TenantId { &self.id } }
//!
//! async fn home(hotel: CurrentTenant<Hotel>) -> String {
//!     format!("Welcome to {}", hotel.name)
//! }
//!
//! # async fn run() -> std::io::Result<()> {
//! let store = tenantry::InMemoryStore::<Hotel>::new();
//! let tenancy = Tenancy::builder(store.clone()).build();
//! let middleware = TenancyMiddleware::new(tenancy, SubdomainResolver::new(store, ["example.com"]));
//!
//! HttpServer::new(move || App::new().wrap(middleware.clone()).route("/", web::get().to(home)))
//!     .bind(("127.0.0.1", 8080))?
//!     .run()
//!     .await
//! # }
//! ```
//!
//! The rules are those of every tenantry integration ([`Gate`]): unknown and forbidden tenants get
//! the same `404`, a resolver that lets the client pick the tenant needs an authorizer, and
//! details go to `tracing`, never to the client. Streaming response bodies are polled inside the
//! tenant scope.

#![forbid(unsafe_code)]
#![cfg_attr(docsrs, feature(doc_cfg))]

use std::cell::Cell;
use std::fmt;
use std::future::{Ready, ready};
use std::ops::Deref;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};

use actix_web::body::{BodySize, BoxBody, EitherBody, MessageBody};
use actix_web::dev::{Payload, Service, ServiceRequest, ServiceResponse, Transform};
use actix_web::http::{StatusCode, header};
use actix_web::web::Bytes;
use actix_web::{FromRequest, HttpMessage as _, HttpRequest, HttpResponse, ResponseError};
use http::request::Parts;
use tenantry::resolve::gate::{Decision, Gate, GateBuilder, Rejection};
use tenantry::resolve::{Authorizer, TenantResolver};
use tenantry::{Tenancy, Tenant, TenantContext, TenantStore};

pub use tenantry::resolve::gate::{ConfigError, Mode};

/// Middleware that resolves the tenant of every request and runs the handler as that tenant.
///
/// For each request it resolves the tenant, runs the authorizer if one is set, initializes
/// tenancy (bootstrappers, events) and calls the handler inside the tenant scope, with the
/// [`TenantContext`] in the request extensions.
///
/// | Situation | Response |
/// |---|---|
/// | No tenant identified ([`Mode::Required`]), unknown tenant, malformed identifier, resolvers disagree, authorizer denies | `404 Not Found` |
/// | Bearer token fails verification | `401 Unauthorized` |
/// | An `Initializing` listener vetoes (for example, maintenance mode) | `503 Service Unavailable` |
/// | Store or bootstrapper failure | `500 Internal Server Error` |
pub struct TenancyMiddleware<S, R> {
    shared: Arc<Shared<S, R>>,
}

struct Shared<S, R> {
    tenancy: Tenancy<S>,
    gate: Gate<R>,
}

impl<S, R> Clone for TenancyMiddleware<S, R> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<S, R> fmt::Debug for TenancyMiddleware<S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyMiddleware")
            .field("gate", &self.shared.gate)
            .finish_non_exhaustive()
    }
}

impl<S, R> TenancyMiddleware<S, R>
where
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
{
    /// Creates the middleware in [`Mode::Required`] with no authorizer.
    ///
    /// # Panics
    ///
    /// If the resolver can return
    /// [`Trust::Untrusted`](tenantry::resolve::Trust::Untrusted) results (a header or path
    /// resolver). Those need an authorizer: use [`builder`](Self::builder). This is checked once,
    /// at startup.
    pub fn new(tenancy: Tenancy<S>, resolver: R) -> Self {
        match Self::builder(tenancy, resolver).build() {
            Ok(middleware) => middleware,
            Err(err) => panic!("invalid TenancyMiddleware configuration: {err}"),
        }
    }

    /// Starts building the middleware with options.
    pub fn builder(tenancy: Tenancy<S>, resolver: R) -> TenancyMiddlewareBuilder<S, R> {
        TenancyMiddlewareBuilder {
            tenancy,
            gate: Gate::builder(resolver),
        }
    }
}

/// Builds a [`TenancyMiddleware`]. Created by [`TenancyMiddleware::builder`].
pub struct TenancyMiddlewareBuilder<S, R> {
    tenancy: Tenancy<S>,
    gate: GateBuilder<R>,
}

impl<S, R> fmt::Debug for TenancyMiddlewareBuilder<S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyMiddlewareBuilder")
            .field("gate", &self.gate)
            .finish_non_exhaustive()
    }
}

impl<S, R> TenancyMiddlewareBuilder<S, R>
where
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
{
    /// Sets the authorizer. It runs for every resolved tenant, whatever the trust level.
    #[must_use]
    pub fn authorizer(mut self, authorizer: impl Authorizer<Parts>) -> Self {
        self.gate = self.gate.authorizer(authorizer);
        self
    }

    /// Lets requests without an identifiable tenant through ([`Mode::Optional`]).
    #[must_use]
    pub fn optional(mut self) -> Self {
        self.gate = self.gate.optional();
        self
    }

    /// Accepts a resolver that selects the tenant from client input without an authorizer.
    ///
    /// Any client can then act as any tenant by changing a header or a path. Only use this when
    /// something else in front of the service already guarantees the value, or in development.
    #[must_use]
    pub fn allow_untrusted_resolution(mut self) -> Self {
        self.gate = self.gate.allow_untrusted_resolution();
        self
    }

    /// Builds the middleware.
    ///
    /// # Errors
    ///
    /// [`ConfigError::MissingAuthorizer`] if the resolver can let the client pick the tenant and
    /// no authorizer is set.
    pub fn build(self) -> Result<TenancyMiddleware<S, R>, ConfigError> {
        Ok(TenancyMiddleware {
            shared: Arc::new(Shared {
                tenancy: self.tenancy,
                gate: self.gate.build()?,
            }),
        })
    }
}

impl<Svc, S, R, B> Transform<Svc, ServiceRequest> for TenancyMiddleware<S, R>
where
    Svc: Service<ServiceRequest, Response = ServiceResponse<B>, Error = actix_web::Error> + 'static,
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
    B: MessageBody + 'static,
{
    type Response = ServiceResponse<EitherBody<TenantBody<B>>>;
    type Error = actix_web::Error;
    type Transform = TenancyService<Svc, S, R>;
    type InitError = ();
    type Future = Ready<Result<Self::Transform, ()>>;

    fn new_transform(&self, service: Svc) -> Self::Future {
        ready(Ok(TenancyService {
            service: Rc::new(service),
            shared: Arc::clone(&self.shared),
        }))
    }
}

/// The service produced by [`TenancyMiddleware`].
pub struct TenancyService<Svc, S, R> {
    service: Rc<Svc>,
    shared: Arc<Shared<S, R>>,
}

impl<Svc, S, R> fmt::Debug for TenancyService<Svc, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyService").finish_non_exhaustive()
    }
}

type LocalBoxFuture<T> = Pin<Box<dyn Future<Output = T>>>;

impl<Svc, S, R, B> Service<ServiceRequest> for TenancyService<Svc, S, R>
where
    Svc: Service<ServiceRequest, Response = ServiceResponse<B>, Error = actix_web::Error> + 'static,
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
    B: MessageBody + 'static,
{
    type Response = ServiceResponse<EitherBody<TenantBody<B>>>;
    type Error = actix_web::Error;
    type Future = LocalBoxFuture<Result<Self::Response, Self::Error>>;

    actix_web::dev::forward_ready!(service);

    fn call(&self, req: ServiceRequest) -> Self::Future {
        let service = Rc::clone(&self.service);
        let shared = Arc::clone(&self.shared);
        Box::pin(async move { shared.handle(service, req).await })
    }
}

impl<S, R> Shared<S, R>
where
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
{
    async fn handle<Svc, B>(
        &self,
        service: Rc<Svc>,
        req: ServiceRequest,
    ) -> Result<ServiceResponse<EitherBody<TenantBody<B>>>, actix_web::Error>
    where
        Svc: Service<ServiceRequest, Response = ServiceResponse<B>, Error = actix_web::Error>,
        B: MessageBody,
    {
        let Some(parts) = parts_of(&req) else {
            tracing::debug!("request head could not be read for tenant resolution");
            return Ok(reject(req, Rejection::NotFound));
        };
        let tenant = match self.gate.decide(&parts).await {
            Decision::Tenant(tenant) => tenant,
            Decision::NoTenant => {
                outcome("no_tenant");
                let res = service.call(req).await?;
                return Ok(res
                    .map_body(|_, body| TenantBody { ctx: None, body })
                    .map_into_left_body());
            }
            Decision::Reject(why) => return Ok(reject(req, why)),
        };

        // The request goes into the tenant scope, but must come back if tenancy fails to
        // initialize, to answer it: Actix forbids cloning it before routing.
        let slot = Rc::new(Cell::new(Some(req)));
        let inner = Rc::clone(&slot);
        let result = self
            .tenancy
            .run(tenant, async move {
                let req = inner.take()?;
                // `run` installed the context; hand it to the handler through the extensions too,
                // and keep it alive in the response body.
                let Ok(ctx) = tenantry::current() else {
                    inner.set(Some(req));
                    return None;
                };
                req.extensions_mut().insert(ctx.clone());
                Some(service.call(req).await.map(|res| {
                    res.map_body(|_, body| TenantBody {
                        ctx: Some(ctx),
                        body,
                    })
                }))
            })
            .await;

        let why = match result {
            Ok(Some(response)) => {
                outcome("tenant");
                return response.map(ServiceResponse::map_into_left_body);
            }
            Ok(None) => {
                tracing::error!("tenant context missing inside Tenancy::run");
                Rejection::Internal
            }
            Err(err) => Rejection::initialization_failed(&err),
        };
        match slot.take() {
            Some(req) => Ok(reject(req, why)),
            None => Err(actix_web::error::ErrorInternalServerError("internal error")),
        }
    }
}

/// The request head as `http::request::Parts`, which tenantry's resolvers read. Body and
/// extensions aren't copied.
fn parts_of(req: &ServiceRequest) -> Option<Parts> {
    use actix_web::http::Version as V;

    let version = match req.version() {
        V::HTTP_09 => http::Version::HTTP_09,
        V::HTTP_10 => http::Version::HTTP_10,
        V::HTTP_2 => http::Version::HTTP_2,
        V::HTTP_3 => http::Version::HTTP_3,
        _ => http::Version::HTTP_11,
    };
    let mut builder = http::Request::builder()
        .method(req.method().as_str())
        .uri(req.uri().to_string())
        .version(version);
    for (name, value) in req.headers() {
        builder = builder.header(name.as_str(), value.as_bytes());
    }
    builder.body(()).ok().map(|r| r.into_parts().0)
}

fn reject<B>(req: ServiceRequest, why: Rejection) -> ServiceResponse<EitherBody<B>> {
    outcome(why.outcome());
    let status = StatusCode::from_u16(why.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut res = HttpResponse::build(status);
    res.content_type("text/plain; charset=utf-8");
    if why.challenges_bearer() {
        res.insert_header((header::WWW_AUTHENTICATE, "Bearer"));
    }
    req.into_response(res.body(why.message()))
        .map_into_right_body()
}

/// Counts a request by how the middleware handled it (feature `metrics`). No tenant label: that
/// would be unbounded cardinality.
#[allow(clippy::missing_const_for_fn)]
fn outcome(outcome: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!("tenantry_requests_total", "outcome" => outcome).increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = outcome;
}

pin_project_lite::pin_project! {
    /// A response body polled inside the request's tenant scope.
    ///
    /// Actix polls a streaming body after the handler returns, outside the tenant scope, so code
    /// producing it would find no tenant. This body re-enters the scope on every poll.
    pub struct TenantBody<B> {
        ctx: Option<TenantContext>,
        #[pin]
        body: B,
    }
}

impl<B> fmt::Debug for TenantBody<B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantBody")
            .field("tenant", &self.ctx.as_ref().map(TenantContext::id))
            .finish_non_exhaustive()
    }
}

impl<B: MessageBody> MessageBody for TenantBody<B> {
    type Error = B::Error;

    fn size(&self) -> BodySize {
        self.body.size()
    }

    fn poll_next(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Bytes, Self::Error>>> {
        let this = self.project();
        match this.ctx {
            Some(ctx) => ctx.sync_scope(|| this.body.poll_next(cx)),
            None => this.body.poll_next(cx),
        }
    }
}

/// The current tenant, as `T`. Dereferences to `T`.
///
/// Requires the request to have been through a [`TenancyMiddleware`].
///
/// # Rejections
///
/// - `404` if the request has no tenant;
/// - `500` if the tenant isn't a `T` (an application bug, logged).
///
/// `Option<CurrentTenant<T>>` is `None` for a request without a tenant. Note that Actix turns
/// *any* extractor error into `None` there, the wrong-type bug included; it is still logged.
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

impl<T: Tenant> FromRequest for CurrentTenant<T> {
    type Error = ExtractError;
    type Future = Ready<Result<Self, ExtractError>>;

    fn from_request(req: &HttpRequest, _payload: &mut Payload) -> Self::Future {
        ready(context(req).and_then(|ctx| {
            ctx.tenant_arc::<T>().map(Self).map_err(|err| {
                tracing::error!(error = %err, "CurrentTenant extractor used with the wrong tenant type");
                ExtractError::Misconfigured
            })
        }))
    }
}

/// The current tenant's database: `Db(db)` gives a [`TenantDb`](tenantry_sqlx::TenantDb).
///
/// PostgreSQL by default; `Db<MySql>` and `Db<Sqlite>` for the other engines (with the matching
/// `tenantry-sqlx` feature). Requires a [`TenancyMiddleware`] and a `SqlxBootstrapper` for the
/// same engine. No connection is opened by extracting it.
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
impl<DB: tenantry_sqlx::Backend> fmt::Debug for Db<DB> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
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
impl<DB: tenantry_sqlx::Backend> FromRequest for Db<DB> {
    type Error = ExtractError;
    type Future = Ready<Result<Self, ExtractError>>;

    fn from_request(req: &HttpRequest, _payload: &mut Payload) -> Self::Future {
        ready(context(req).and_then(|ctx| {
            match ctx.get::<tenantry_sqlx::generic::TenantDb<DB>>() {
                Ok(db) => Ok(Self(db.clone())),
                Err(err) => {
                    tracing::error!(error = %err, "Db extractor used without a SqlxBootstrapper for this engine");
                    Err(ExtractError::Misconfigured)
                }
            }
        }))
    }
}

/// Why a tenantry extractor rejected a request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ExtractError {
    /// The request has no tenant: `404 not found`.
    NoTenant,
    /// The application's wiring is wrong (details in the logs): `500 internal server error`.
    Misconfigured,
}

impl fmt::Display for ExtractError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::NoTenant => "not found",
            Self::Misconfigured => "internal server error",
        })
    }
}

impl ResponseError for ExtractError {
    fn status_code(&self) -> StatusCode {
        match self {
            Self::NoTenant => StatusCode::NOT_FOUND,
            Self::Misconfigured => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }

    fn error_response(&self) -> HttpResponse<BoxBody> {
        HttpResponse::build(self.status_code())
            .content_type("text/plain; charset=utf-8")
            .body(self.to_string())
    }
}

/// The context the middleware put in the request extensions.
fn context(req: &HttpRequest) -> Result<TenantContext, ExtractError> {
    req.extensions()
        .get::<TenantContext>()
        .cloned()
        .ok_or_else(|| {
            tracing::debug!(
                "no tenant context in the request (missing TenancyMiddleware, or no tenant)"
            );
            ExtractError::NoTenant
        })
}
