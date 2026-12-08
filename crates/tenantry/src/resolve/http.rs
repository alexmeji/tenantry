//! Resolvers for HTTP requests, over [`http::request::Parts`].
//!
//! `http` is the vocabulary crate shared by hyper, axum, tonic and the rest of the ecosystem, so
//! these resolvers work with any of them.

use std::sync::Arc;

use http::request::Parts;
use http::{HeaderName, header};

use super::{Resolution, ResolveError, Resolved, TenantResolver, Trust};
use crate::TenantId;
use crate::error::BoxError;
use crate::store::TenantStore;

/// Where a request's host comes from, and how strictly it is checked.
///
/// The default reads the `Host` header (HTTP/1) or the URI authority (HTTP/2 `:authority`) and
/// rejects requests where they are ambiguous: several `Host` headers, or a `Host` that disagrees
/// with the authority. Proxy headers are ignored unless you opt in, because any client can send
/// them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum HostSource {
    /// `Host` / `:authority` only.
    #[default]
    Direct,
    /// `X-Forwarded-Host` when present, else [`Direct`](Self::Direct).
    ///
    /// Only use this behind a proxy that **overwrites** `X-Forwarded-Host`; otherwise clients can
    /// pick any host.
    TrustedProxy,
}

const X_FORWARDED_HOST: HeaderName = HeaderName::from_static("x-forwarded-host");

impl HostSource {
    /// The request's host, normalized: lowercase, without port or trailing dot.
    ///
    /// Returns `Ok(None)` if the request has no host, or its host is an IP literal.
    ///
    /// # Errors
    ///
    /// [`ResolveError::Invalid`] if the host is ambiguous or malformed.
    pub fn host(self, parts: &Parts) -> Result<Option<String>, ResolveError> {
        if self == Self::TrustedProxy
            && let Some(forwarded) = single_header(parts, &X_FORWARDED_HOST)?
        {
            if forwarded.contains(',') {
                return Err(ResolveError::Invalid("multiple forwarded hosts"));
            }
            return normalize(forwarded);
        }

        let raw_header = single_header(parts, &header::HOST)?;
        let header = raw_header.map(normalize).transpose()?.flatten();
        let authority = parts
            .uri
            .authority()
            .map(|a| normalize(a.host()))
            .transpose()?
            .flatten();
        match (header, authority) {
            (Some(h), Some(a)) if h != a => {
                Err(ResolveError::Invalid("host and authority disagree"))
            }
            // A `Host` that names no domain (an IP literal, or empty) beside a domain in the
            // request target disagrees too: a proxy routing on `Host` and this resolver would see
            // different requests.
            (None, Some(_)) if raw_header.is_some() => {
                Err(ResolveError::Invalid("host and authority disagree"))
            }
            (Some(h), _) => Ok(Some(h)),
            (None, a) => Ok(a),
        }
    }
}

fn single_header<'a>(parts: &'a Parts, name: &HeaderName) -> Result<Option<&'a str>, ResolveError> {
    let mut values = parts.headers.get_all(name).iter();
    let Some(first) = values.next() else {
        return Ok(None);
    };
    if values.next().is_some() {
        return Err(ResolveError::Invalid("duplicate header"));
    }
    first
        .to_str()
        .map(Some)
        .map_err(|_| ResolveError::Invalid("non-ascii header"))
}

fn normalize(raw: &str) -> Result<Option<String>, ResolveError> {
    let raw = raw.trim();
    // IPv6 literal: never a tenant domain.
    if raw.starts_with('[') {
        return Ok(None);
    }
    let host = match raw.rsplit_once(':') {
        Some((host, port)) if port.bytes().all(|b| b.is_ascii_digit()) => host,
        Some(_) => return Err(ResolveError::Invalid("malformed host")),
        None => raw,
    };
    let host = host.strip_suffix('.').unwrap_or(host).to_ascii_lowercase();
    if host.is_empty() {
        return Ok(None);
    }
    if !host
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'.')
        || host.split('.').any(str::is_empty)
    {
        return Err(ResolveError::Invalid("malformed host"));
    }
    // IPv4 literal: never a tenant domain.
    if host.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
        return Ok(None);
    }
    Ok(Some(host))
}

fn parse_id(raw: &str) -> Result<TenantId, ResolveError> {
    TenantId::new(raw).map_err(|_| ResolveError::Invalid("malformed tenant id"))
}

async fn find<S: TenantStore>(
    store: &S,
    id: &TenantId,
    trust: Trust,
) -> Result<Resolution<S::Tenant>, ResolveError> {
    match store.find(id).await? {
        Some(tenant) => Ok(Resolution::Found(Resolved { tenant, trust })),
        None => Err(ResolveError::NotFound),
    }
}

/// Resolves the tenant that owns the request's full host, with
/// [`TenantStore::find_by_domain`]. [`Trust::Routing`].
///
/// Skips if the host isn't registered to any tenant, so it chains with [`SubdomainResolver`].
///
/// **Reserve your own domains.** If tenants can register custom domains, a tenant could register
/// another tenant's subdomain (`globex.example.com`) or your central domain, and this resolver,
/// tried first, would serve those hosts as the attacker. [`reserve`](Self::reserve) the domains
/// you own: hosts equal to or under them are never looked up here.
///
/// ```
/// # use tenantry::{InMemoryStore, Tenant, TenantId};
/// # use tenantry::resolve::ResolverExt as _;
/// # use tenantry::resolve::http::{DomainResolver, SubdomainResolver};
/// # #[derive(Clone)] struct Hotel { id: TenantId }
/// # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
/// # let store = InMemoryStore::<Hotel>::new();
/// let resolver = DomainResolver::new(store.clone())
///     .reserve(["example.com"])
///     .or(SubdomainResolver::new(store, ["example.com"]));
/// ```
#[derive(Debug, Clone)]
pub struct DomainResolver<S> {
    store: S,
    source: HostSource,
    reserved: Arc<[String]>,
}

impl<S: TenantStore> DomainResolver<S> {
    /// Creates a domain resolver over `store`.
    pub fn new(store: S) -> Self {
        Self {
            store,
            source: HostSource::Direct,
            reserved: Arc::from([]),
        }
    }

    /// Sets where the host is read from.
    #[must_use]
    pub fn host_source(mut self, source: HostSource) -> Self {
        self.source = source;
        self
    }

    /// Domains this resolver never looks up: each one and every host under it. Pass your central
    /// domains (the ones given to [`SubdomainResolver`]), so that no tenant's custom domain can
    /// take over another tenant's subdomain or your own pages. Adds to earlier calls.
    #[must_use]
    pub fn reserve<I, D>(mut self, domains: I) -> Self
    where
        I: IntoIterator<Item = D>,
        D: AsRef<str>,
    {
        let mut reserved = self.reserved.to_vec();
        reserved.extend(
            domains
                .into_iter()
                .map(|d| d.as_ref().trim_end_matches('.').to_ascii_lowercase()),
        );
        self.reserved = reserved.into();
        self
    }

    fn is_reserved(&self, host: &str) -> bool {
        self.reserved.iter().any(|domain| {
            host == domain
                || host
                    .strip_suffix(domain.as_str())
                    .is_some_and(|rest| rest.ends_with('.'))
        })
    }
}

impl<S: TenantStore> TenantResolver<Parts> for DomainResolver<S> {
    type Tenant = S::Tenant;

    fn trust(&self) -> Trust {
        Trust::Routing
    }

    async fn resolve(&self, parts: &Parts) -> Result<Resolution<S::Tenant>, ResolveError> {
        let Some(host) = self.source.host(parts)? else {
            return Ok(Resolution::Skip);
        };
        if self.is_reserved(&host) {
            return Ok(Resolution::Skip);
        }
        Ok(match self.store.find_by_domain(&host).await? {
            Some(tenant) => Resolution::Found(Resolved {
                tenant,
                trust: Trust::Routing,
            }),
            None => Resolution::Skip,
        })
    }
}

/// Resolves `{id}.{central domain}`: `acme.example.com` is tenant `acme`. [`Trust::Routing`].
///
/// - The bare central domain (`example.com`) and hosts outside the central domains skip.
/// - Ignored labels ([`ignore`](Self::ignore), `www` by default) skip.
/// - Nested subdomains (`a.b.example.com`) and malformed ids are rejected.
/// - A well-formed id with no tenant is [`ResolveError::NotFound`].
#[derive(Debug, Clone)]
pub struct SubdomainResolver<S> {
    store: S,
    central: Arc<[String]>,
    ignored: Arc<[String]>,
    source: HostSource,
}

impl<S: TenantStore> SubdomainResolver<S> {
    /// Creates a subdomain resolver under the given central domains.
    pub fn new<I, D>(store: S, central_domains: I) -> Self
    where
        I: IntoIterator<Item = D>,
        D: AsRef<str>,
    {
        Self {
            store,
            central: central_domains
                .into_iter()
                .map(|d| d.as_ref().trim_end_matches('.').to_ascii_lowercase())
                .collect(),
            ignored: Arc::from([String::from("www")]),
            source: HostSource::Direct,
        }
    }

    /// Labels that never name a tenant (replaces the default, `www`).
    #[must_use]
    pub fn ignore<I, L>(mut self, labels: I) -> Self
    where
        I: IntoIterator<Item = L>,
        L: AsRef<str>,
    {
        self.ignored = labels
            .into_iter()
            .map(|l| l.as_ref().to_ascii_lowercase())
            .collect();
        self
    }

    /// Sets where the host is read from.
    #[must_use]
    pub fn host_source(mut self, source: HostSource) -> Self {
        self.source = source;
        self
    }

    /// The subdomain label of `host`, if `host` is under a central domain.
    ///
    /// A central domain itself is never a tenant, even under another central domain
    /// (`app.example.com` with central `example.com` and `app.example.com`). When several match,
    /// the longest wins, so the result doesn't depend on the order they were given in.
    fn label<'h>(&self, host: &'h str) -> Option<&'h str> {
        if self.central.iter().any(|central| central == host) {
            return None;
        }
        self.central
            .iter()
            .filter_map(|central| {
                let label = host.strip_suffix(central.as_str())?.strip_suffix('.')?;
                Some((central.len(), label))
            })
            .max_by_key(|(len, _)| *len)
            .map(|(_, label)| label)
    }
}

impl<S: TenantStore> TenantResolver<Parts> for SubdomainResolver<S> {
    type Tenant = S::Tenant;

    fn trust(&self) -> Trust {
        Trust::Routing
    }

    async fn resolve(&self, parts: &Parts) -> Result<Resolution<S::Tenant>, ResolveError> {
        let Some(host) = self.source.host(parts)? else {
            return Ok(Resolution::Skip);
        };
        let Some(label) = self.label(&host) else {
            return Ok(Resolution::Skip);
        };
        if label.contains('.') {
            return Err(ResolveError::Invalid("nested subdomain"));
        }
        if self.ignored.iter().any(|i| i == label) {
            return Ok(Resolution::Skip);
        }
        find(&self.store, &parse_id(label)?, Trust::Routing).await
    }
}

/// Resolves the tenant id from a request header. [`Trust::Untrusted`]: needs an
/// [`Authorizer`](super::Authorizer).
#[derive(Debug, Clone)]
pub struct HeaderResolver<S> {
    store: S,
    name: HeaderName,
}

impl<S: TenantStore> HeaderResolver<S> {
    /// Creates a resolver reading the header `name` (for example `x-tenant`).
    ///
    /// # Panics
    ///
    /// If `name` is not a valid header name. Header names are set at startup, so this is a
    /// configuration error.
    pub fn new(store: S, name: &str) -> Self {
        let name =
            HeaderName::try_from(name).unwrap_or_else(|_| panic!("invalid header name: {name:?}"));
        Self { store, name }
    }
}

impl<S: TenantStore> TenantResolver<Parts> for HeaderResolver<S> {
    type Tenant = S::Tenant;

    fn trust(&self) -> Trust {
        Trust::Untrusted
    }

    async fn resolve(&self, parts: &Parts) -> Result<Resolution<S::Tenant>, ResolveError> {
        match single_header(parts, &self.name)? {
            None => Ok(Resolution::Skip),
            Some(value) => find(&self.store, &parse_id(value.trim())?, Trust::Untrusted).await,
        }
    }
}

/// Resolves the tenant id from a path segment, with a pattern such as `/t/{tenant}` or
/// `/{tenant}`. [`Trust::Untrusted`]: needs an [`Authorizer`](super::Authorizer).
///
/// Paths that don't match the pattern's prefix skip. The path is not rewritten: declare the
/// segment in your routes too (for example `/t/{tenant}/bookings`).
///
/// Percent-encoded segments are rejected rather than decoded: a tenant id never needs encoding.
#[derive(Debug, Clone)]
pub struct PathResolver<S> {
    store: S,
    /// Literal segments before the placeholder.
    prefix: Arc<[String]>,
}

impl<S: TenantStore> PathResolver<S> {
    /// Creates a path resolver from `pattern`, which must end in a `{tenant}` segment.
    ///
    /// # Panics
    ///
    /// If the pattern doesn't end with `/{tenant}`. Patterns are set at startup, so this is a
    /// configuration error.
    pub fn new(store: S, pattern: &str) -> Self {
        let mut segments: Vec<&str> = pattern.split('/').filter(|s| !s.is_empty()).collect();
        assert_eq!(
            segments.pop(),
            Some("{tenant}"),
            "path pattern must end with `/{{tenant}}`: {pattern:?}"
        );
        assert!(
            segments.iter().all(|s| !s.contains('{')),
            "path pattern must contain a single placeholder: {pattern:?}"
        );
        Self {
            store,
            prefix: segments.into_iter().map(String::from).collect(),
        }
    }
}

impl<S: TenantStore> TenantResolver<Parts> for PathResolver<S> {
    type Tenant = S::Tenant;

    fn trust(&self) -> Trust {
        Trust::Untrusted
    }

    async fn resolve(&self, parts: &Parts) -> Result<Resolution<S::Tenant>, ResolveError> {
        let mut segments = parts.uri.path().split('/').filter(|s| !s.is_empty());
        for literal in self.prefix.iter() {
            if segments.next() != Some(literal.as_str()) {
                return Ok(Resolution::Skip);
            }
        }
        match segments.next() {
            None => Ok(Resolution::Skip),
            Some(segment) => find(&self.store, &parse_id(segment)?, Trust::Untrusted).await,
        }
    }
}

/// Verifies a bearer token and extracts the tenant it was issued for.
///
/// Implement it with your token library: check the signature, expiry, audience and issuer, then
/// return the tenant claim. **Never** return a claim from a token you haven't verified.
///
/// ```
/// use tenantry::{BoxError, TenantId};
/// use tenantry::resolve::http::TokenVerifier;
///
/// struct MyVerifier;
///
/// impl TokenVerifier for MyVerifier {
///     async fn tenant_of(&self, token: &str) -> Result<Option<TenantId>, BoxError> {
///         // let claims = my_jwt_lib::verify(token, &key)?; // signature, exp, aud, iss
///         // Ok(claims.tenant.map(TenantId::new).transpose()?)
///         # let _ = token;
///         Ok(None)
///     }
/// }
/// ```
pub trait TokenVerifier: Send + Sync + 'static {
    /// Verifies `token` and returns the tenant it was issued for, or `None` if it carries no
    /// tenant.
    ///
    /// # Errors
    ///
    /// Any verification failure. It is reported as [`ResolveError::Credential`].
    fn tenant_of(
        &self,
        token: &str,
    ) -> impl Future<Output = Result<Option<TenantId>, BoxError>> + Send;
}

/// Resolves the tenant from a verified bearer token (`Authorization: Bearer …`), such as a JWT
/// tenant claim. [`Trust::Verified`].
///
/// Skips when there is no bearer token. A token that fails verification is
/// [`ResolveError::Credential`]; a valid token without a tenant skips.
#[derive(Debug, Clone)]
pub struct BearerTokenResolver<S, V> {
    store: S,
    verifier: V,
}

impl<S: TenantStore, V: TokenVerifier> BearerTokenResolver<S, V> {
    /// Creates a bearer token resolver.
    pub fn new(store: S, verifier: V) -> Self {
        Self { store, verifier }
    }
}

impl<S: TenantStore, V: TokenVerifier> TenantResolver<Parts> for BearerTokenResolver<S, V> {
    type Tenant = S::Tenant;

    fn trust(&self) -> Trust {
        Trust::Verified
    }

    async fn resolve(&self, parts: &Parts) -> Result<Resolution<S::Tenant>, ResolveError> {
        let Some(value) = single_header(parts, &header::AUTHORIZATION)? else {
            return Ok(Resolution::Skip);
        };
        let Some(token) = value
            .split_once(' ')
            .filter(|(scheme, _)| scheme.eq_ignore_ascii_case("bearer"))
            .map(|(_, token)| token.trim())
        else {
            return Ok(Resolution::Skip);
        };
        match self
            .verifier
            .tenant_of(token)
            .await
            .map_err(ResolveError::Credential)?
        {
            None => Ok(Resolution::Skip),
            Some(id) => find(&self.store, &id, Trust::Verified).await,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parts(uri: &str, headers: &[(&str, &str)]) -> Parts {
        let mut req = http::Request::builder().uri(uri);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        req.body(()).unwrap().into_parts().0
    }

    #[test]
    fn host_normalization() {
        let host = |h: &str| HostSource::Direct.host(&parts("/", &[("host", h)]));
        assert_eq!(
            host("Acme.Example.COM").unwrap().as_deref(),
            Some("acme.example.com")
        );
        assert_eq!(
            host("acme.example.com:8080").unwrap().as_deref(),
            Some("acme.example.com")
        );
        assert_eq!(
            host("acme.example.com.").unwrap().as_deref(),
            Some("acme.example.com")
        );
        assert_eq!(host("127.0.0.1:3000").unwrap(), None);
        assert_eq!(host("[::1]:3000").unwrap(), None);
        assert!(host("acme..example.com").is_err());
        assert!(host("acme.example.com:x").is_err());
        assert!(host("acme_example.com").is_err());
    }

    #[test]
    fn ambiguous_hosts_are_rejected() {
        let dup = parts("/", &[("host", "a.example.com"), ("host", "b.example.com")]);
        assert!(HostSource::Direct.host(&dup).is_err());

        let conflict = parts("http://b.example.com/", &[("host", "a.example.com")]);
        assert!(HostSource::Direct.host(&conflict).is_err());

        // A Host naming no domain beside a domain in the request target.
        for host in ["127.0.0.1", ".", "[::1]:8080"] {
            let ip = parts("http://victim.example.com/", &[("host", host)]);
            assert!(HostSource::Direct.host(&ip).is_err(), "{host}");
        }

        let agree = parts("http://a.example.com:80/", &[("host", "a.example.com")]);
        assert_eq!(
            HostSource::Direct.host(&agree).unwrap().as_deref(),
            Some("a.example.com")
        );
    }

    #[test]
    fn central_domains_are_never_tenants() {
        #[derive(Clone)]
        struct T(crate::TenantId);
        impl crate::Tenant for T {
            fn id(&self) -> &crate::TenantId {
                &self.0
            }
        }
        let store = crate::InMemoryStore::<T>::new();
        for central in [
            ["app.example.com", "example.com"],
            ["example.com", "app.example.com"],
        ] {
            let resolver = SubdomainResolver::new(store.clone(), central);
            // A central domain is not the tenant `app`, whatever the order.
            assert_eq!(resolver.label("app.example.com"), None);
            // The longest central domain wins.
            assert_eq!(resolver.label("acme.app.example.com"), Some("acme"));
            assert_eq!(resolver.label("acme.example.com"), Some("acme"));
        }
    }

    #[test]
    fn forwarded_host_only_when_trusted() {
        let p = parts(
            "/",
            &[
                ("host", "proxy.internal"),
                ("x-forwarded-host", "acme.example.com"),
            ],
        );
        assert_eq!(
            HostSource::Direct.host(&p).unwrap().as_deref(),
            Some("proxy.internal")
        );
        assert_eq!(
            HostSource::TrustedProxy.host(&p).unwrap().as_deref(),
            Some("acme.example.com")
        );

        let list = parts("/", &[("x-forwarded-host", "a.example.com, b.example.com")]);
        assert!(HostSource::TrustedProxy.host(&list).is_err());
    }
}
