//! [`TenancyLayer`]: resolves the tenant of every request and runs the inner service as it.

use std::fmt;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::request::Parts;
use http::{Request, Response, StatusCode, header};
use http_body::Body;
use tenantry::resolve::gate::{Decision, Gate, GateBuilder, Rejection};
use tenantry::resolve::{Authorizer, TenantResolver};
use tenantry::{Tenancy, TenancyError, TenantStore};
use tower_layer::Layer;
use tower_service::Service;

use crate::body::TenantBody;

pub use tenantry::resolve::gate::{ConfigError, Mode};

/// A [`Layer`] that resolves the tenant of every request and runs the inner service as that
/// tenant.
///
/// For each request it:
///
/// 1. resolves the tenant with the [`TenantResolver`];
/// 2. runs the [`Authorizer`], if one is set (required when the resolver can return
///    [`Trust::Untrusted`](tenantry::resolve::Trust::Untrusted) results);
/// 3. initializes tenancy (bootstrappers, events) and calls the inner service inside the tenant
///    scope, with the [`TenantContext`](tenantry::TenantContext) in the request extensions;
/// 4. wraps the response body in a [`TenantBody`], so streaming bodies stay in the tenant scope.
///
/// # Rejections
///
/// | Situation | Response |
/// |---|---|
/// | No tenant identified ([`Mode::Required`]), unknown tenant, malformed identifier, resolvers disagree, authorizer denies | `404 Not Found` |
/// | Bearer token fails verification | `401 Unauthorized` |
/// | An `Initializing` listener vetoes (for example, maintenance mode) | `503 Service Unavailable` |
/// | Store or bootstrapper failure | `500 Internal Server Error` |
///
/// Unknown and forbidden tenants get the same response, so clients can't probe which tenants
/// exist. Details go to `tracing`, never to the client.
///
/// # Example
///
/// ```
/// # use tenantry::{InMemoryStore, Tenant, TenantId, Tenancy};
/// # #[derive(Clone)] struct Hotel { id: TenantId }
/// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
/// use tenantry::resolve::ResolverExt as _;
/// use tenantry::resolve::http::{DomainResolver, SubdomainResolver};
/// use tenantry_tower::TenancyLayer;
///
/// let store = InMemoryStore::<Hotel>::new();
/// let tenancy = Tenancy::builder(store.clone()).build();
/// let resolver = DomainResolver::new(store.clone()).or(SubdomainResolver::new(store, ["example.com"]));
///
/// let layer = TenancyLayer::new(tenancy, resolver);
/// // Router::new().route(...).layer(layer)
/// ```
pub struct TenancyLayer<S, R> {
    shared: Arc<Shared<S, R>>,
}

struct Shared<S, R> {
    tenancy: Tenancy<S>,
    gate: Gate<R>,
}

impl<S, R> Clone for TenancyLayer<S, R> {
    fn clone(&self) -> Self {
        Self {
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<S, R> fmt::Debug for TenancyLayer<S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyLayer")
            .field("gate", &self.shared.gate)
            .finish_non_exhaustive()
    }
}

impl<S, R> TenancyLayer<S, R>
where
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
{
    /// Creates a layer in [`Mode::Required`] with no authorizer.
    ///
    /// # Panics
    ///
    /// If the resolver can return [`Trust::Untrusted`](tenantry::resolve::Trust::Untrusted) results (a header or path resolver).
    /// Those need an authorizer: use [`builder`](Self::builder). This is checked once, at
    /// startup.
    pub fn new(tenancy: Tenancy<S>, resolver: R) -> Self {
        match Self::builder(tenancy, resolver).build() {
            Ok(layer) => layer,
            Err(err) => panic!("invalid TenancyLayer configuration: {err}"),
        }
    }

    /// Starts building a layer with options.
    pub fn builder(tenancy: Tenancy<S>, resolver: R) -> TenancyLayerBuilder<S, R> {
        TenancyLayerBuilder {
            tenancy,
            gate: Gate::builder(resolver),
        }
    }
}

/// Builds a [`TenancyLayer`]. Created by [`TenancyLayer::builder`].
pub struct TenancyLayerBuilder<S, R> {
    tenancy: Tenancy<S>,
    gate: GateBuilder<R>,
}

impl<S, R> fmt::Debug for TenancyLayerBuilder<S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyLayerBuilder")
            .field("gate", &self.gate)
            .finish_non_exhaustive()
    }
}

impl<S, R> TenancyLayerBuilder<S, R>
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
    /// something else in front of the service already guarantees the value (an API gateway that
    /// sets the header after authenticating the caller), or in development.
    #[must_use]
    pub fn allow_untrusted_resolution(mut self) -> Self {
        self.gate = self.gate.allow_untrusted_resolution();
        self
    }

    /// Builds the layer.
    ///
    /// # Errors
    ///
    /// [`ConfigError::MissingAuthorizer`] if the resolver can return [`Trust::Untrusted`](tenantry::resolve::Trust::Untrusted)
    /// results, no authorizer is set, and [`allow_untrusted_resolution`](Self::allow_untrusted_resolution)
    /// wasn't called.
    pub fn build(self) -> Result<TenancyLayer<S, R>, ConfigError> {
        Ok(TenancyLayer {
            shared: Arc::new(Shared {
                tenancy: self.tenancy,
                gate: self.gate.build()?,
            }),
        })
    }
}

impl<Svc, S, R> Layer<Svc> for TenancyLayer<S, R> {
    type Service = TenancyService<Svc, S, R>;

    fn layer(&self, inner: Svc) -> Self::Service {
        TenancyService {
            inner,
            shared: Arc::clone(&self.shared),
        }
    }
}

/// The service produced by [`TenancyLayer`].
pub struct TenancyService<Svc, S, R> {
    inner: Svc,
    shared: Arc<Shared<S, R>>,
}

impl<Svc: Clone, S, R> Clone for TenancyService<Svc, S, R> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
            shared: Arc::clone(&self.shared),
        }
    }
}

impl<Svc, S, R> fmt::Debug for TenancyService<Svc, S, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenancyService").finish_non_exhaustive()
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

impl<Svc, S, R, ReqBody, ResBody> Service<Request<ReqBody>> for TenancyService<Svc, S, R>
where
    Svc: Service<Request<ReqBody>, Response = Response<ResBody>> + Clone + Send + 'static,
    Svc::Future: Send + 'static,
    Svc::Error: Send + 'static,
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
    ReqBody: Send + 'static,
    ResBody: Body<Data = Bytes> + Send + 'static,
{
    type Response = Response<TenantBody<ResBody>>;
    type Error = Svc::Error;
    type Future = BoxFuture<Result<Self::Response, Self::Error>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        // `poll_ready` was called on `self.inner`; keep that instance for this call and leave a
        // fresh clone behind for the next one (the standard Tower pattern).
        let clone = self.inner.clone();
        let inner = std::mem::replace(&mut self.inner, clone);
        let shared = Arc::clone(&self.shared);
        Box::pin(shared.handle(inner, req))
    }
}

impl<S, R> Shared<S, R>
where
    S: TenantStore,
    R: TenantResolver<Parts, Tenant = S::Tenant>,
{
    async fn handle<Svc, ReqBody, ResBody>(
        self: Arc<Self>,
        mut inner: Svc,
        req: Request<ReqBody>,
    ) -> Result<Response<TenantBody<ResBody>>, Svc::Error>
    where
        Svc: Service<Request<ReqBody>, Response = Response<ResBody>>,
    {
        let (parts, body) = req.into_parts();

        let tenant = match self.gate.decide(&parts).await {
            Decision::Tenant(tenant) => tenant,
            Decision::NoTenant => {
                outcome("no_tenant");
                let res = inner.call(Request::from_parts(parts, body)).await?;
                return Ok(res.map(TenantBody::unscoped));
            }
            Decision::Reject(rejection) => return Ok(reject(rejection)),
        };

        let mut req = Request::from_parts(parts, body);
        let outcome = self
            .tenancy
            .run(tenant, async move {
                // `run` installed the context; hand it to the handler through the extensions too,
                // and keep it alive in the response body.
                let ctx = tenantry::current().ok()?;
                req.extensions_mut().insert(ctx.clone());
                Some(
                    inner
                        .call(req)
                        .await
                        .map(|res| res.map(|body| TenantBody::scoped(ctx, body))),
                )
            })
            .await;

        match outcome {
            Ok(Some(result)) => {
                self::outcome("tenant");
                result
            }
            Ok(None) => {
                self::outcome("error");
                tracing::error!("tenant context missing inside Tenancy::run");
                Ok(rejection(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "internal error",
                ))
            }
            Err(err) => Ok(init_rejection(&err)),
        }
    }
}

/// Counts a request by how the layer handled it (feature `metrics`): `tenant`, `no_tenant`,
/// `not_found`, `forbidden`, `unauthorized`, `unavailable` or `error`. No tenant label: that would
/// be unbounded cardinality.
#[allow(clippy::missing_const_for_fn)]
fn outcome(outcome: &'static str) {
    #[cfg(feature = "metrics")]
    metrics::counter!("tenantry_requests_total", "outcome" => outcome).increment(1);
    #[cfg(not(feature = "metrics"))]
    let _ = outcome;
}

pub(crate) fn rejection<B>(status: StatusCode, message: &'static str) -> Response<TenantBody<B>> {
    let mut res = Response::new(TenantBody::rejection(message));
    *res.status_mut() = status;
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    res
}

pub(crate) fn not_found<B>() -> Response<TenantBody<B>> {
    rejection(StatusCode::NOT_FOUND, "not found")
}

fn reject<B>(why: Rejection) -> Response<TenantBody<B>> {
    outcome(why.outcome());
    let status = StatusCode::from_u16(why.status()).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR);
    let mut res = rejection(status, why.message());
    if why.challenges_bearer() {
        res.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            http::HeaderValue::from_static("Bearer"),
        );
    }
    res
}

fn init_rejection<B>(err: &TenancyError) -> Response<TenantBody<B>> {
    match err {
        TenancyError::Listener {
            event: "initializing",
            ..
        } => {
            outcome("unavailable");
            tracing::info!(
                error = err as &dyn std::error::Error,
                "tenant initialization vetoed"
            );
            rejection(StatusCode::SERVICE_UNAVAILABLE, "service unavailable")
        }
        _ => {
            outcome("error");
            tracing::error!(
                error = err as &dyn std::error::Error,
                "tenant initialization failed"
            );
            rejection(StatusCode::INTERNAL_SERVER_ERROR, "internal error")
        }
    }
}
