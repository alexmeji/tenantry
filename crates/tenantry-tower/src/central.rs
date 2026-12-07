//! [`CentralOnlyLayer`]: keeps central routes off tenant domains.

use std::collections::HashSet;
use std::fmt;
use std::sync::Arc;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::{Request, Response};
use http_body::Body;
use tenantry::resolve::http::HostSource;
use tower_layer::Layer;
use tower_service::Service;

use crate::body::TenantBody;
use crate::layer::not_found;

/// A [`Layer`] that only lets requests for the central domains through. Everything else gets
/// `404 Not Found`.
///
/// Put it on central routes (sign-up, admin, marketing pages), which have no tenant. Without it,
/// those routes are also reachable on every tenant's domain, a footgun Laravel tenancy documents
/// for v3.
///
/// ```
/// use tenantry_tower::CentralOnlyLayer;
///
/// let layer = CentralOnlyLayer::new(["example.com", "www.example.com"]);
/// // Router::new().route("/signup", post(signup)).layer(layer)
/// ```
#[derive(Clone)]
pub struct CentralOnlyLayer {
    shared: Arc<Central>,
}

struct Central {
    hosts: HashSet<String>,
    source: HostSource,
}

impl CentralOnlyLayer {
    /// Allows only the given hosts (compared case-insensitively, ports ignored).
    pub fn new<I, H>(hosts: I) -> Self
    where
        I: IntoIterator<Item = H>,
        H: AsRef<str>,
    {
        Self {
            shared: Arc::new(Central {
                hosts: hosts
                    .into_iter()
                    .map(|h| h.as_ref().trim_end_matches('.').to_ascii_lowercase())
                    .collect(),
                source: HostSource::Direct,
            }),
        }
    }

    /// Sets where the host is read from.
    #[must_use]
    pub fn host_source(self, source: HostSource) -> Self {
        let hosts = self.shared.hosts.clone();
        Self {
            shared: Arc::new(Central { hosts, source }),
        }
    }
}

impl fmt::Debug for CentralOnlyLayer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CentralOnlyLayer")
            .field("hosts", &self.shared.hosts)
            .field("source", &self.shared.source)
            .finish()
    }
}

impl<Svc> Layer<Svc> for CentralOnlyLayer {
    type Service = CentralOnlyService<Svc>;

    fn layer(&self, inner: Svc) -> Self::Service {
        CentralOnlyService {
            inner,
            shared: Arc::clone(&self.shared),
        }
    }
}

/// The service produced by [`CentralOnlyLayer`].
#[derive(Clone)]
pub struct CentralOnlyService<Svc> {
    inner: Svc,
    shared: Arc<Central>,
}

impl<Svc> fmt::Debug for CentralOnlyService<Svc> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("CentralOnlyService").finish_non_exhaustive()
    }
}

impl<Svc, ReqBody, ResBody> Service<Request<ReqBody>> for CentralOnlyService<Svc>
where
    Svc: Service<Request<ReqBody>, Response = Response<ResBody>>,
    Svc::Future: Send + 'static,
    Svc::Error: Send + 'static,
    ResBody: Body<Data = Bytes> + Send + 'static,
{
    type Response = Response<TenantBody<ResBody>>;
    type Error = Svc::Error;
    type Future =
        std::pin::Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, req: Request<ReqBody>) -> Self::Future {
        let (parts, body) = req.into_parts();
        let allowed = matches!(
            self.shared.source.host(&parts),
            Ok(Some(host)) if self.shared.hosts.contains(&host)
        );
        if !allowed {
            tracing::debug!("request for a central route on a non-central host");
            return Box::pin(std::future::ready(Ok(not_found())));
        }
        let fut = self.inner.call(Request::from_parts(parts, body));
        Box::pin(async move { Ok(fut.await?.map(TenantBody::unscoped)) })
    }
}
