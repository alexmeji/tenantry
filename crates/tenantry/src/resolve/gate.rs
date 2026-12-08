//! [`Gate`]: the framework-neutral decision every web integration makes for a request.
//!
//! Resolve the tenant, run the authorizer, and decide: serve as a tenant, serve without one, or
//! reject. `tenantry-tower` and `tenantry-actix` turn the [`Decision`] into their own response
//! types, so the security rules live in one place.

use std::fmt;

use http::request::Parts;

use crate::resolve::{Authorizer, DynAuthorizer, Resolution, ResolveError, TenantResolver, Trust};

/// What to do with a request that no resolver identifies.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum Mode {
    /// Reject it with `404 Not Found`. The default: tenant routes fail closed.
    #[default]
    Required,
    /// Serve it without a tenant (routes shared by tenants and the central app). The handler sees
    /// no tenant, and tenant lookups in it fail.
    Optional,
}

/// A configuration error, reported when building a [`Gate`].
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ConfigError {
    /// The resolver can pick the tenant from client input, and no [`Authorizer`] is set.
    #[error(
        "the resolver can select the tenant from client input (a header or a path), so an \
         authorizer is required; set one with `.authorizer(...)`, or opt out explicitly with \
         `.allow_untrusted_resolution()`"
    )]
    MissingAuthorizer,
}

/// The outcome of [`Gate::decide`].
#[derive(Debug)]
pub enum Decision<T> {
    /// Serve the request as this tenant.
    Tenant(T),
    /// No tenant identified, and the gate is [`Mode::Optional`]: serve without one.
    NoTenant,
    /// Don't serve it.
    Reject(Rejection),
}

/// Why a request is rejected, and how to answer it.
///
/// [`NotFound`](Self::NotFound) and [`Forbidden`](Self::Forbidden) must get the same response
/// (`404`), so clients can't tell an unknown tenant from one they may not use. They are separate
/// only for metrics and logs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Rejection {
    /// No tenant identified, an unknown tenant, a malformed identifier, or resolvers that
    /// disagree.
    NotFound,
    /// The authorizer denied the tenant. Answer exactly like `NotFound`.
    Forbidden,
    /// A bearer token failed verification.
    Unauthorized,
    /// An `Initializing` listener vetoed the tenant (for example, maintenance mode).
    Unavailable,
    /// The tenant store, or tenancy initialization, failed.
    Internal,
}

impl Rejection {
    /// The rejection for a request whose tenancy failed to initialize (from
    /// [`Tenancy::run`](crate::Tenancy::run)): `Unavailable` for a listener veto, `Internal`
    /// otherwise. Logs the error.
    #[must_use]
    pub fn initialization_failed(err: &crate::TenancyError) -> Self {
        if let crate::TenancyError::Listener {
            event: "initializing",
            ..
        } = err
        {
            tracing::info!(
                error = err as &dyn std::error::Error,
                "tenant initialization vetoed"
            );
            Self::Unavailable
        } else {
            tracing::error!(
                error = err as &dyn std::error::Error,
                "tenant initialization failed"
            );
            Self::Internal
        }
    }

    /// The HTTP status to answer with: 404, 401, 503 or 500.
    #[must_use]
    pub fn status(self) -> u16 {
        match self {
            Self::NotFound | Self::Forbidden => 404,
            Self::Unauthorized => 401,
            Self::Unavailable => 503,
            Self::Internal => 500,
        }
    }

    /// A short, fixed body for the response. Never details: those go to `tracing`.
    #[must_use]
    pub fn message(self) -> &'static str {
        match self {
            Self::NotFound | Self::Forbidden => "not found",
            Self::Unauthorized => "unauthorized",
            Self::Unavailable => "service unavailable",
            Self::Internal => "internal error",
        }
    }

    /// Whether the response needs `WWW-Authenticate: Bearer`.
    #[must_use]
    pub fn challenges_bearer(self) -> bool {
        self == Self::Unauthorized
    }

    /// A label for metrics: `not_found`, `forbidden`, `unauthorized`, `unavailable` or `error`.
    #[must_use]
    pub fn outcome(self) -> &'static str {
        match self {
            Self::NotFound => "not_found",
            Self::Forbidden => "forbidden",
            Self::Unauthorized => "unauthorized",
            Self::Unavailable => "unavailable",
            Self::Internal => "error",
        }
    }
}

/// Resolves and authorizes the tenant of HTTP requests. Built once, shared by every request.
///
/// ```
/// # use tenantry::{InMemoryStore, Tenant, TenantId};
/// # #[derive(Clone)] struct Hotel { id: TenantId }
/// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
/// use tenantry::resolve::gate::Gate;
/// use tenantry::resolve::http::SubdomainResolver;
///
/// let store = InMemoryStore::<Hotel>::new();
/// let gate = Gate::builder(SubdomainResolver::new(store, ["example.com"])).build()?;
/// # Ok::<(), tenantry::resolve::gate::ConfigError>(())
/// ```
pub struct Gate<R> {
    resolver: R,
    authorizer: Option<Box<dyn DynAuthorizer<Parts>>>,
    mode: Mode,
}

impl<R> fmt::Debug for Gate<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Gate")
            .field("mode", &self.mode)
            .field("authorizer", &self.authorizer.is_some())
            .finish_non_exhaustive()
    }
}

/// Configures a [`Gate`].
pub struct GateBuilder<R> {
    resolver: R,
    authorizer: Option<Box<dyn DynAuthorizer<Parts>>>,
    mode: Mode,
    allow_untrusted: bool,
}

impl<R> fmt::Debug for GateBuilder<R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("GateBuilder")
            .field("mode", &self.mode)
            .field("authorizer", &self.authorizer.is_some())
            .field("allow_untrusted", &self.allow_untrusted)
            .finish_non_exhaustive()
    }
}

impl<R: TenantResolver<Parts>> Gate<R> {
    /// Configures a gate around `resolver`: [`Mode::Required`], no authorizer.
    pub fn builder(resolver: R) -> GateBuilder<R> {
        GateBuilder {
            resolver,
            authorizer: None,
            mode: Mode::Required,
            allow_untrusted: false,
        }
    }

    /// The gate's mode.
    #[must_use]
    pub fn mode(&self) -> Mode {
        self.mode
    }

    /// Decides what to do with the request `parts`.
    pub async fn decide(&self, parts: &Parts) -> Decision<R::Tenant> {
        let resolved = match self.resolver.resolve(parts).await {
            Ok(Resolution::Found(resolved)) => resolved,
            Ok(Resolution::Skip) => {
                return match self.mode {
                    Mode::Required => {
                        tracing::debug!("no tenant identified for a tenant-only route");
                        Decision::Reject(Rejection::NotFound)
                    }
                    Mode::Optional => Decision::NoTenant,
                };
            }
            Err(err) => return Decision::Reject(resolve_rejection(&err)),
        };

        if let Some(authorizer) = &self.authorizer
            && let Err(err) = authorizer
                .authorize_dyn(parts, &resolved.tenant, resolved.trust)
                .await
        {
            tracing::debug!(
                tenant = %crate::Tenant::id(&resolved.tenant),
                error = &*err as &dyn std::error::Error,
                "tenant access denied"
            );
            return Decision::Reject(Rejection::Forbidden);
        }
        Decision::Tenant(resolved.tenant)
    }
}

fn resolve_rejection(err: &ResolveError) -> Rejection {
    match err {
        ResolveError::Credential(_) => {
            tracing::debug!(
                error = err as &dyn std::error::Error,
                "tenant credential rejected"
            );
            Rejection::Unauthorized
        }
        ResolveError::Store(_) => {
            tracing::error!(
                error = err as &dyn std::error::Error,
                "tenant resolution failed"
            );
            Rejection::Internal
        }
        _ => {
            tracing::debug!(error = err as &dyn std::error::Error, "tenant not resolved");
            Rejection::NotFound
        }
    }
}

impl<R: TenantResolver<Parts>> GateBuilder<R> {
    /// Sets the authorizer. It runs for every resolved tenant, whatever the trust level.
    #[must_use]
    pub fn authorizer(mut self, authorizer: impl Authorizer<Parts>) -> Self {
        self.authorizer = Some(Box::new(authorizer));
        self
    }

    /// Lets requests without an identifiable tenant through ([`Mode::Optional`]).
    #[must_use]
    pub fn optional(mut self) -> Self {
        self.mode = Mode::Optional;
        self
    }

    /// Accepts a resolver that selects the tenant from client input without an authorizer.
    ///
    /// Any client can then act as any tenant by changing a header or a path. Only use this when
    /// something else in front of the service already guarantees the value (an API gateway that
    /// sets the header after authenticating the caller), or in development.
    #[must_use]
    pub fn allow_untrusted_resolution(mut self) -> Self {
        self.allow_untrusted = true;
        self
    }

    /// Builds the gate.
    ///
    /// # Errors
    ///
    /// [`ConfigError::MissingAuthorizer`] if the resolver can return [`Trust::Untrusted`]
    /// results, no authorizer is set, and
    /// [`allow_untrusted_resolution`](Self::allow_untrusted_resolution) wasn't called.
    pub fn build(self) -> Result<Gate<R>, ConfigError> {
        if self.resolver.trust() == Trust::Untrusted
            && self.authorizer.is_none()
            && !self.allow_untrusted
        {
            return Err(ConfigError::MissingAuthorizer);
        }
        Ok(Gate {
            resolver: self.resolver,
            authorizer: self.authorizer,
            mode: self.mode,
        })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::resolve::http::{HeaderResolver, SubdomainResolver};
    use crate::{InMemoryStore, Tenant, TenantId};

    #[derive(Clone)]
    struct Hotel {
        id: TenantId,
    }
    impl Tenant for Hotel {
        fn id(&self) -> &TenantId {
            &self.id
        }
    }

    fn parts(host: &str) -> Parts {
        http::Request::builder()
            .header("host", host)
            .body(())
            .unwrap()
            .into_parts()
            .0
    }

    #[test]
    fn unknown_and_forbidden_tenants_look_the_same() {
        let (a, b) = (Rejection::NotFound, Rejection::Forbidden);
        assert_eq!((a.status(), a.message()), (b.status(), b.message()));
        assert!(Rejection::Unauthorized.challenges_bearer());
        assert!(!Rejection::Forbidden.challenges_bearer());
    }

    #[test]
    fn client_chosen_tenants_need_an_authorizer() {
        let store = InMemoryStore::<Hotel>::new();
        let err = Gate::builder(HeaderResolver::new(store.clone(), "x-tenant"))
            .build()
            .unwrap_err();
        assert!(matches!(err, ConfigError::MissingAuthorizer));
        assert!(
            Gate::builder(HeaderResolver::new(store, "x-tenant"))
                .allow_untrusted_resolution()
                .build()
                .is_ok()
        );
    }

    #[tokio::test]
    async fn modes_decide_unidentified_requests() {
        let store = InMemoryStore::with_tenants([Hotel {
            id: TenantId::new("acme").unwrap(),
        }]);
        let resolver = || SubdomainResolver::new(store.clone(), ["example.com"]);
        let required = Gate::builder(resolver()).build().unwrap();
        let optional = Gate::builder(resolver()).optional().build().unwrap();

        assert!(matches!(
            required.decide(&parts("acme.example.com")).await,
            Decision::Tenant(h) if h.id.as_str() == "acme"
        ));
        assert!(matches!(
            required.decide(&parts("example.com")).await,
            Decision::Reject(Rejection::NotFound)
        ));
        assert!(matches!(
            optional.decide(&parts("example.com")).await,
            Decision::NoTenant
        ));
        // An unknown tenant is rejected even when the tenant is optional.
        assert!(matches!(
            optional.decide(&parts("nobody.example.com")).await,
            Decision::Reject(Rejection::NotFound)
        ));
    }
}
