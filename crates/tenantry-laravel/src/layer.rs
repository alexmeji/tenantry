//! [`TenantConnectionLayer`]: runs each tenant request with the tenant's connection as the
//! default connection.

use std::convert::Infallible;
use std::fmt;
use std::pin::Pin;
use std::task::{Context, Poll};

use http::{Request, Response, StatusCode, header};
use tower_layer::Layer;
use tower_service::Service;

use crate::{Error, TenantConnections};

/// A [`Layer`] that runs each request in a tenant scope with the tenant's connection as the
/// default connection, through [`TenantConnections::scope`].
///
/// Goes inside [`TenancyLayer`](tenantry_tower::TenancyLayer), which sets the tenant scope.
/// Requests without a tenant (a central route in [`Mode::Optional`](tenantry_tower::Mode)) pass
/// through with the application's own default connection.
///
/// | Situation | Response |
/// |---|---|
/// | The budget stays full for the acquire timeout | `503 Service Unavailable` |
/// | The tenant id doesn't make a valid name | `404 Not Found` |
///
/// **Sessions are bound to their tenant.** On a route with a session (the `web` group), the
/// session records the tenant it started under. A session cookie replayed on another tenant's
/// host is invalidated before the handler runs, so the handler sees a new, empty session: a
/// user signed in at `acme` is a guest at `globex`, even with one session store and one
/// `APP_KEY` for every tenant.
///
/// The scope covers the handler. A streaming response body that queries the database while it
/// is sent runs after the scope, with the application's default connection: query before you
/// return the response.
#[derive(Clone, Debug)]
pub struct TenantConnectionLayer {
    connections: TenantConnections,
}

impl TenantConnectionLayer {
    /// A layer over `connections`.
    #[must_use]
    pub const fn new(connections: TenantConnections) -> Self {
        Self { connections }
    }
}

impl<S> Layer<S> for TenantConnectionLayer {
    type Service = TenantConnectionService<S>;

    fn layer(&self, inner: S) -> Self::Service {
        TenantConnectionService {
            inner,
            connections: self.connections.clone(),
        }
    }
}

/// The service produced by [`TenantConnectionLayer`].
#[derive(Clone)]
pub struct TenantConnectionService<S> {
    inner: S,
    connections: TenantConnections,
}

impl<S> fmt::Debug for TenantConnectionService<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TenantConnectionService")
            .finish_non_exhaustive()
    }
}

type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send + 'static>>;

impl<S, ReqBody, ResBody> Service<Request<ReqBody>> for TenantConnectionService<S>
where
    S: Service<Request<ReqBody>, Response = Response<ResBody>, Error = Infallible>
        + Clone
        + Send
        + 'static,
    S::Future: Send + 'static,
    ReqBody: Send + 'static,
    ResBody: From<&'static str> + Send + 'static,
{
    type Response = Response<ResBody>;
    type Error = Infallible;
    type Future = BoxFuture<Result<Self::Response, Infallible>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Infallible>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let clone = self.inner.clone();
        let mut inner = std::mem::replace(&mut self.inner, clone);
        let connections = self.connections.clone();
        Box::pin(async move {
            let Ok(ctx) = tenantry::current() else {
                return inner.call(req).await;
            };
            if let Some(session) = req.extensions().get::<laravel::session::Session>()
                && let Err(err) = bind_session(session, ctx.id())
            {
                return Ok(rejection(&err));
            }
            match connections.scope(inner.call(req)).await {
                Ok(result) => result,
                Err(err) => Ok(rejection(&err)),
            }
        })
    }
}

/// The session key that records which tenant a session belongs to.
const SESSION_TENANT: &str = "_tenantry_tenant";

/// Binds `session` to tenant `id`, or empties it if it belongs to another tenant.
fn bind_session(session: &laravel::session::Session, id: &tenantry::TenantId) -> Result<(), Error> {
    match session.get::<String>(SESSION_TENANT) {
        Some(owner) if owner == id.as_str() => return Ok(()),
        Some(owner) => {
            tracing::warn!(tenant = %id, session_tenant = %owner, "a session from another tenant was replayed; invalidating it");
            session.invalidate().map_err(Error::Laravel)?;
        }
        None => {}
    }
    session.put(SESSION_TENANT, id.as_str());
    Ok(())
}

fn rejection<B: From<&'static str>>(err: &Error) -> Response<B> {
    let (status, message) = match err {
        Error::Exhausted => (StatusCode::SERVICE_UNAVAILABLE, "service unavailable"),
        Error::InvalidName(_) => (StatusCode::NOT_FOUND, "not found"),
        _ => (StatusCode::INTERNAL_SERVER_ERROR, "internal error"),
    };
    if status == StatusCode::INTERNAL_SERVER_ERROR {
        tracing::error!(error = %err, "tenant connection failed");
    } else {
        tracing::warn!(error = %err, "tenant connection refused");
    }
    let mut res = Response::new(B::from(message));
    *res.status_mut() = status;
    res.headers_mut().insert(
        header::CONTENT_TYPE,
        http::HeaderValue::from_static("text/plain; charset=utf-8"),
    );
    res
}
