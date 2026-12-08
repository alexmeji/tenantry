//! Identifying the tenant of an incoming request.
//!
//! A [`TenantResolver`] looks at a request and either finds a tenant, says it doesn't apply
//! ([`Resolution::Skip`]), or fails. Resolvers compose with [`ResolverExt`]:
//!
//! - [`or`](ResolverExt::or) tries a second resolver when the first one skips.
//! - [`must_match`](ResolverExt::must_match) requires a second resolver to agree with the first.
//!
//! The core is generic over the request type. HTTP resolvers, over `http::request::Parts`, live
//! in [`http`] (feature `http`).

#[cfg(feature = "http")]
pub mod gate;
#[cfg(feature = "http")]
pub mod http;
#[cfg(feature = "jwt-jsonwebtoken")]
pub mod jwt;

use crate::bootstrap::BoxFuture;
use crate::error::{BoxError, StoreError};
use crate::{AnyTenant, Tenant};

/// How much the source of a tenant identifier can be trusted.
///
/// Ordered from least to most trusted, so `a.min(b)` is the trust of a choice between two
/// resolvers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
#[non_exhaustive]
pub enum Trust {
    /// From raw client input: a header, a path segment, a query parameter. Anyone can send any
    /// value, so an [`Authorizer`] must confirm the caller may act as that tenant.
    Untrusted,
    /// From routing the operator controls: the request's host matched a domain registered to the
    /// tenant.
    Routing,
    /// From a credential whose signature was verified (for example, a JWT claim).
    Verified,
}

/// A tenant found by a resolver, with the trust level of the source that identified it.
#[derive(Debug, Clone)]
pub struct Resolved<T> {
    /// The tenant.
    pub tenant: T,
    /// How the tenant was identified.
    pub trust: Trust,
}

/// The outcome of a successful resolution.
#[derive(Debug, Clone)]
pub enum Resolution<T> {
    /// The resolver identified the tenant.
    Found(Resolved<T>),
    /// The resolver does not apply to this request: there is no identifier it understands (no
    /// header, a host outside its domains). The next resolver in a chain is tried.
    Skip,
}

/// Why a resolver failed. A failure stops the chain: the next resolver is **not** tried, so a
/// fallback can never "rescue" a request whose identifier was bad.
///
/// Error messages never include the request's values: they come from untrusted input.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum ResolveError {
    /// The request carries a well-formed identifier, but no such tenant exists.
    #[error("tenant not found")]
    NotFound,
    /// The request's identifier is malformed (an invalid id, a duplicated or conflicting header).
    #[error("invalid tenant identifier: {0}")]
    Invalid(&'static str),
    /// Two resolvers that must agree ([`ResolverExt::must_match`]) found different tenants, or
    /// the second found none.
    #[error("tenant identifiers disagree")]
    Mismatch,
    /// A credential failed verification.
    #[error("credential rejected")]
    Credential(#[source] BoxError),
    /// The tenant store failed.
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// Identifies the tenant of a request of type `Req`.
///
/// Implementations return [`Resolution::Skip`] when the request has nothing they understand, and
/// an error when it has something but it is wrong: an unknown tenant, a malformed id.
pub trait TenantResolver<Req: ?Sized>: Send + Sync + 'static {
    /// The tenant type this resolver produces.
    type Tenant: Tenant;

    /// The lowest [`Trust`] this resolver can produce. Integrations use it at startup to require
    /// an [`Authorizer`] when client input can select the tenant.
    fn trust(&self) -> Trust;

    /// Resolves the tenant of `req`.
    fn resolve(
        &self,
        req: &Req,
    ) -> impl Future<Output = Result<Resolution<Self::Tenant>, ResolveError>> + Send;
}

/// Combinators for [`TenantResolver`]s.
pub trait ResolverExt<Req: ?Sized>: TenantResolver<Req> + Sized {
    /// Tries `self`, and `other` if `self` skips. An error from `self` stops the chain.
    ///
    /// ```
    /// # use tenantry::{InMemoryStore, Tenant, TenantId};
    /// # #[derive(Clone)] struct Hotel { id: TenantId }
    /// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
    /// # let store = InMemoryStore::<Hotel>::new();
    /// use tenantry::resolve::ResolverExt as _;
    /// use tenantry::resolve::http::{DomainResolver, SubdomainResolver};
    ///
    /// let resolver = DomainResolver::new(store.clone())
    ///     .reserve(["example.com"])
    ///     .or(SubdomainResolver::new(store, ["example.com"]));
    /// ```
    fn or<B>(self, other: B) -> Or<Self, B>
    where
        B: TenantResolver<Req, Tenant = Self::Tenant>,
    {
        Or {
            first: self,
            second: other,
        }
    }

    /// Requires `check` to identify the same tenant as `self`.
    ///
    /// If `self` finds a tenant, `check` must find the same one, or resolution fails with
    /// [`ResolveError::Mismatch`]. If `self` skips, the result is a skip. Use it for defense in
    /// depth, for example so a valid token for tenant A can't be used on tenant B's domain:
    ///
    /// ```
    /// # use tenantry::{InMemoryStore, Tenant, TenantId, BoxError};
    /// # #[derive(Clone)] struct Hotel { id: TenantId }
    /// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
    /// # struct MyJwtVerifier;
    /// # impl tenantry::resolve::http::TokenVerifier for MyJwtVerifier {
    /// #     async fn tenant_of(&self, _: &str) -> Result<Option<TenantId>, BoxError> { Ok(None) }
    /// # }
    /// # let store = InMemoryStore::<Hotel>::new();
    /// use tenantry::resolve::ResolverExt as _;
    /// use tenantry::resolve::http::{BearerTokenResolver, SubdomainResolver};
    ///
    /// let resolver = SubdomainResolver::new(store.clone(), ["api.example.com"])
    ///     .must_match(BearerTokenResolver::new(store, MyJwtVerifier));
    /// ```
    fn must_match<B>(self, check: B) -> MustMatch<Self, B>
    where
        B: TenantResolver<Req, Tenant = Self::Tenant>,
    {
        MustMatch {
            primary: self,
            check,
        }
    }
}

impl<Req: ?Sized, R: TenantResolver<Req>> ResolverExt<Req> for R {}

/// Tries one resolver, then another. Created by [`ResolverExt::or`].
#[derive(Debug, Clone)]
pub struct Or<A, B> {
    first: A,
    second: B,
}

impl<Req, A, B> TenantResolver<Req> for Or<A, B>
where
    Req: Sync + ?Sized,
    A: TenantResolver<Req>,
    B: TenantResolver<Req, Tenant = A::Tenant>,
{
    type Tenant = A::Tenant;

    fn trust(&self) -> Trust {
        self.first.trust().min(self.second.trust())
    }

    async fn resolve(&self, req: &Req) -> Result<Resolution<A::Tenant>, ResolveError> {
        match self.first.resolve(req).await? {
            found @ Resolution::Found(_) => Ok(found),
            Resolution::Skip => self.second.resolve(req).await,
        }
    }
}

/// Requires two resolvers to agree. Created by [`ResolverExt::must_match`].
#[derive(Debug, Clone)]
pub struct MustMatch<A, B> {
    primary: A,
    check: B,
}

impl<Req, A, B> TenantResolver<Req> for MustMatch<A, B>
where
    Req: Sync + ?Sized,
    A: TenantResolver<Req>,
    B: TenantResolver<Req, Tenant = A::Tenant>,
{
    type Tenant = A::Tenant;

    fn trust(&self) -> Trust {
        // Both sources must agree, so the result is as trustworthy as the stronger one.
        self.primary.trust().max(self.check.trust())
    }

    async fn resolve(&self, req: &Req) -> Result<Resolution<A::Tenant>, ResolveError> {
        let primary = match self.primary.resolve(req).await {
            Ok(Resolution::Found(primary)) => primary,
            Ok(Resolution::Skip) => return Ok(Resolution::Skip),
            Err(err @ ResolveError::Store(_)) => return Err(err),
            // Check the credential anyway: a bad one must get the same answer whether or not
            // the tenant exists, or the answer tells an anonymous caller which tenants exist.
            Err(err) => {
                return Err(match self.check.resolve(req).await {
                    Err(credential @ ResolveError::Credential(_)) => credential,
                    _ => err,
                });
            }
        };
        match self.check.resolve(req).await {
            Ok(Resolution::Found(check)) if check.tenant.id() == primary.tenant.id() => {
                Ok(Resolution::Found(Resolved {
                    tenant: primary.tenant,
                    trust: primary.trust.max(check.trust),
                }))
            }
            Ok(_) => Err(ResolveError::Mismatch),
            Err(err) => Err(err),
        }
    }
}

/// Decides whether the caller of a request may act as the resolved tenant.
///
/// Runs after resolution and before tenancy initializes. Required when a resolver can return
/// [`Trust::Untrusted`] results (a header or a path picks the tenant): without it, anyone could
/// act as any tenant by changing a header.
///
/// A denial is reported to the client exactly like an unknown tenant, so tenants can't be
/// enumerated.
pub trait Authorizer<Req: ?Sized>: Send + Sync + 'static {
    /// Returns `Ok(())` if the caller of `req` may act as `tenant`.
    fn authorize(
        &self,
        req: &Req,
        tenant: &dyn AnyTenant,
        trust: Trust,
    ) -> impl Future<Output = Result<(), BoxError>> + Send;
}

/// Object-safe version of [`Authorizer`], for integrations that store one behind a pointer.
#[doc(hidden)]
pub trait DynAuthorizer<Req: ?Sized>: Send + Sync + 'static {
    fn authorize_dyn<'a>(
        &'a self,
        req: &'a Req,
        tenant: &'a dyn AnyTenant,
        trust: Trust,
    ) -> BoxFuture<'a, Result<(), BoxError>>;
}

impl<Req: ?Sized + Sync, A: Authorizer<Req>> DynAuthorizer<Req> for A {
    fn authorize_dyn<'a>(
        &'a self,
        req: &'a Req,
        tenant: &'a dyn AnyTenant,
        trust: Trust,
    ) -> BoxFuture<'a, Result<(), BoxError>> {
        Box::pin(self.authorize(req, tenant, trust))
    }
}
