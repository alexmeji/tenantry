//! The response body wrapper that keeps streaming bodies inside the tenant scope.

use std::pin::Pin;
use std::task::{Context, Poll};

use bytes::Bytes;
use http_body::{Body, Frame, SizeHint};
use http_body_util::Full;
use tenantry::TenantContext;

pin_project_lite::pin_project! {
    /// The response body produced by the tenantry layers.
    ///
    /// A service's future completes as soon as the response *headers* are ready. A streaming
    /// body (server-sent events, a large download, a gRPC stream) is polled **afterwards**,
    /// outside the request's tenant scope, so code producing it would find no tenant. This body
    /// re-enters the tenant scope on every poll, so streaming code sees the same tenant as the
    /// handler.
    ///
    /// It also carries the layers' own rejection responses.
    pub struct TenantBody<B> {
        ctx: Option<TenantContext>,
        #[pin]
        kind: Kind<B>,
    }
}

pin_project_lite::pin_project! {
    #[project = KindProj]
    enum Kind<B> {
        Inner { #[pin] body: B },
        Rejection { body: Full<Bytes> },
    }
}

impl<B> TenantBody<B> {
    /// Wraps `body`, polling it inside `ctx`'s scope.
    pub(crate) fn scoped(ctx: TenantContext, body: B) -> Self {
        Self {
            ctx: Some(ctx),
            kind: Kind::Inner { body },
        }
    }

    /// Wraps `body` without a tenant scope.
    pub(crate) fn unscoped(body: B) -> Self {
        Self {
            ctx: None,
            kind: Kind::Inner { body },
        }
    }

    /// A rejection body with a short plain-text message.
    pub(crate) fn rejection(message: &'static str) -> Self {
        Self {
            ctx: None,
            kind: Kind::Rejection {
                body: Full::new(Bytes::from_static(message.as_bytes())),
            },
        }
    }
}

impl<B> Body for TenantBody<B>
where
    B: Body<Data = Bytes>,
{
    type Data = Bytes;
    type Error = B::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, B::Error>>> {
        let this = self.project();
        match this.kind.project() {
            KindProj::Inner { body } => match this.ctx {
                Some(ctx) => ctx.sync_scope(|| body.poll_frame(cx)),
                None => body.poll_frame(cx),
            },
            KindProj::Rejection { body } => Pin::new(body)
                .poll_frame(cx)
                .map_err(|never| match never {}),
        }
    }

    fn is_end_stream(&self) -> bool {
        match &self.kind {
            Kind::Inner { body } => body.is_end_stream(),
            Kind::Rejection { body } => body.is_end_stream(),
        }
    }

    fn size_hint(&self) -> SizeHint {
        match &self.kind {
            Kind::Inner { body } => body.size_hint(),
            Kind::Rejection { body } => body.size_hint(),
        }
    }
}

impl<B> std::fmt::Debug for TenantBody<B> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TenantBody")
            .field("tenant", &self.ctx.as_ref().map(TenantContext::id))
            .field(
                "kind",
                &match self.kind {
                    Kind::Inner { .. } => "inner",
                    Kind::Rejection { .. } => "rejection",
                },
            )
            .finish()
    }
}
