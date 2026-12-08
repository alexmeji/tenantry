//! Per-tenant names in shared stores: cache keys, object storage keys, local directories.
//!
//! A shared cache or bucket has no tenant boundary of its own. These types put every tenant's
//! data under a prefix built from its [`TenantId`](crate::TenantId), and refuse input that could climb out of it.
//! Each has a bootstrapper that puts it in the [`TenantContext`](crate::TenantContext), and a
//! `current()` to read it back:
//!
//! | Type | Example | For |
//! |---|---|---|
//! | [`KeyPrefix`] | `cache:acme:3:` | Redis, Memcached, in-process caches |
//! | [`ObjectPrefix`] | `tenants/acme/` | S3 and other object stores |
//! | [`TenantDir`] | `/var/data/tenants/acme` | the local filesystem |
//!
//! A tenant id never contains `:` or `/`, so one tenant's prefix is never the start of another's.
//!
//! ```
//! # use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
//! # #[derive(Clone)] struct Hotel { id: TenantId, cache_epoch: u64 }
//! # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
//! use tenantry::scoped::KeyPrefix;
//!
//! # async fn example(store: InMemoryStore<Hotel>, hotel: Hotel) -> Result<(), Box<dyn std::error::Error>> {
//! let tenancy = Tenancy::builder(store)
//!     .bootstrapper(KeyPrefix::bootstrapper("cache")?.epoch(|h: &Hotel| h.cache_epoch))
//!     .build();
//!
//! tenancy.run(hotel, async {
//!     let keys = KeyPrefix::current()?;
//!     let key = keys.key("rooms:available"); // "cache:acme:3:rooms:available"
//!     // redis::cmd("GET").arg(&key)...
//!     # assert!(key.starts_with("cache:acme:"));
//!     Ok::<_, tenantry::TenancyError>(())
//! }).await??;
//! # Ok(()) }
//! ```

use std::fmt;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;

use crate::error::BoxError;
use crate::{AnyTenant, Bootstrapper, ContextBuilder, TenancyError, Tenant};

/// A name, or a relative path, that was refused.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid {what}: {reason}")]
pub struct InvalidName {
    what: &'static str,
    reason: &'static str,
}

impl InvalidName {
    const fn new(what: &'static str, reason: &'static str) -> Self {
        Self { what, reason }
    }
}

/// A namespace: `[a-z0-9][a-z0-9_.-]*`, at most 64 bytes.
fn validate_namespace(namespace: &str) -> Result<(), InvalidName> {
    let ok = namespace.len() <= 64
        && namespace
            .bytes()
            .next()
            .is_some_and(|b| b.is_ascii_lowercase() || b.is_ascii_digit())
        && namespace.bytes().all(|b| {
            b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'.' | b'-')
        });
    if ok {
        Ok(())
    } else {
        Err(InvalidName::new(
            "namespace",
            "must match [a-z0-9][a-z0-9_.-]* and be at most 64 bytes",
        ))
    }
}

/// Checks a relative key or path: segments separated by `/`, none empty, `.` or `..`.
fn validate_relative(relative: &str) -> Result<(), InvalidName> {
    if relative.is_empty() {
        return Err(InvalidName::new("relative key", "empty"));
    }
    if relative.contains('\0') || relative.contains('\\') {
        return Err(InvalidName::new(
            "relative key",
            "contains a NUL byte or a backslash",
        ));
    }
    if relative
        .split('/')
        .any(|segment| segment.is_empty() || segment == "." || segment == "..")
    {
        return Err(InvalidName::new(
            "relative key",
            "has an empty, `.` or `..` segment, or a leading or trailing `/`",
        ));
    }
    Ok(())
}

type EpochFn = dyn Fn(&dyn AnyTenant) -> Option<u64> + Send + Sync;

/// The current tenant's prefix for keys in a shared key-value store: `{namespace}:{tenant}:`,
/// or `{namespace}:{tenant}:{epoch}:` with an epoch.
///
/// # The epoch
///
/// Deleting all of one tenant's keys from a shared Redis means scanning the whole keyspace. With
/// an epoch read from the tenant ([`epoch`](KeyPrefixBootstrapper::epoch)), incrementing it
/// moves the tenant to a fresh set of keys at once, and the old ones expire with their TTL. Keep
/// the epoch in the tenant's row: with [`CachedStore`](crate::CachedStore) and
/// cross-process invalidation, every process picks up the new value.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct KeyPrefix {
    prefix: Arc<str>,
}

impl KeyPrefix {
    /// A bootstrapper that puts the tenant's prefix in its context, under `namespace`
    /// (`[a-z0-9][a-z0-9_.-]*`).
    ///
    /// # Errors
    ///
    /// If `namespace` is invalid.
    pub fn bootstrapper(namespace: &str) -> Result<KeyPrefixBootstrapper, InvalidName> {
        validate_namespace(namespace)?;
        Ok(KeyPrefixBootstrapper {
            namespace: namespace.into(),
            epoch: None,
        })
    }

    /// The current tenant's prefix.
    ///
    /// # Errors
    ///
    /// [`TenancyError::NoTenant`] outside a tenant scope, and
    /// [`TenancyError::MissingResource`] if the bootstrapper isn't registered.
    pub fn current() -> Result<Self, TenancyError> {
        crate::current()?.get::<Self>().cloned()
    }

    /// The prefix, ending in `:`.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.prefix
    }

    /// `key` under the prefix.
    #[must_use]
    pub fn key(&self, key: &str) -> String {
        let mut full = String::with_capacity(self.prefix.len() + key.len());
        full.push_str(&self.prefix);
        full.push_str(key);
        full
    }

    /// `key` without the prefix, or `None` if it belongs to someone else. For keys read back
    /// from the store, such as the results of `SCAN`.
    #[must_use]
    pub fn strip<'a>(&self, key: &'a str) -> Option<&'a str> {
        key.strip_prefix(&*self.prefix)
    }

    /// A pattern that matches this tenant's keys only (`{prefix}*`), for `SCAN MATCH`.
    #[must_use]
    pub fn pattern(&self) -> String {
        // Tenant ids and namespaces contain no glob characters, so the prefix needs no escaping.
        self.key("*")
    }
}

impl fmt::Debug for KeyPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("KeyPrefix").field(&&*self.prefix).finish()
    }
}

/// Puts a [`KeyPrefix`] in each tenant's context. Created by [`KeyPrefix::bootstrapper`].
pub struct KeyPrefixBootstrapper {
    namespace: Box<str>,
    epoch: Option<Arc<EpochFn>>,
}

impl KeyPrefixBootstrapper {
    /// Adds an epoch to the prefix, read from the tenant with `epoch`.
    ///
    /// A tenant that isn't a `T` fails initialization: an application bug, reported rather than
    /// served without its epoch.
    #[must_use]
    pub fn epoch<T: Tenant>(mut self, epoch: impl Fn(&T) -> u64 + Send + Sync + 'static) -> Self {
        self.epoch = Some(Arc::new(move |tenant: &dyn AnyTenant| {
            tenant.downcast_ref::<T>().map(&epoch)
        }));
        self
    }
}

impl fmt::Debug for KeyPrefixBootstrapper {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyPrefixBootstrapper")
            .field("namespace", &self.namespace)
            .field("epoch", &self.epoch.is_some())
            .finish()
    }
}

impl Bootstrapper for KeyPrefixBootstrapper {
    async fn bootstrap(&self, ctx: &mut ContextBuilder) -> Result<(), BoxError> {
        let prefix = match &self.epoch {
            None => format!("{}:{}:", self.namespace, ctx.id()),
            Some(epoch) => {
                let epoch = epoch(ctx.tenant()).ok_or_else(|| {
                    format!(
                        "KeyPrefix epoch configured for another tenant type than {}",
                        ctx.tenant().type_name()
                    )
                })?;
                format!("{}:{}:{epoch}:", self.namespace, ctx.id())
            }
        };
        ctx.insert(KeyPrefix {
            prefix: prefix.into(),
        });
        Ok(())
    }
}

/// The current tenant's prefix in an object store: `{base}/{tenant}/`.
///
/// [`key`](Self::key) refuses relative keys with empty, `.` or `..` segments. Object stores
/// don't resolve those, but tools that sync a bucket to disk do.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct ObjectPrefix {
    prefix: Arc<str>,
}

impl ObjectPrefix {
    /// A bootstrapper that puts the tenant's prefix in its context, under `base` (a valid
    /// relative key such as `tenants` or `uploads/tenants`).
    ///
    /// # Errors
    ///
    /// If `base` is invalid.
    pub fn bootstrapper(base: &str) -> Result<ObjectPrefixBootstrapper, InvalidName> {
        validate_relative(base)?;
        Ok(ObjectPrefixBootstrapper { base: base.into() })
    }

    /// The current tenant's prefix.
    ///
    /// # Errors
    ///
    /// [`TenancyError::NoTenant`] outside a tenant scope, and
    /// [`TenancyError::MissingResource`] if the bootstrapper isn't registered.
    pub fn current() -> Result<Self, TenancyError> {
        crate::current()?.get::<Self>().cloned()
    }

    /// The prefix, ending in `/`. Use it to list the tenant's objects.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.prefix
    }

    /// The full key of `relative` (such as `invoices/2026/01.pdf`).
    ///
    /// # Errors
    ///
    /// If `relative` is empty, or has an empty, `.` or `..` segment, a backslash or a NUL byte.
    pub fn key(&self, relative: &str) -> Result<String, InvalidName> {
        validate_relative(relative)?;
        Ok(format!("{}{relative}", self.prefix))
    }

    /// `key` without the prefix, or `None` if it belongs to someone else.
    #[must_use]
    pub fn strip<'a>(&self, key: &'a str) -> Option<&'a str> {
        key.strip_prefix(&*self.prefix)
    }
}

impl fmt::Debug for ObjectPrefix {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ObjectPrefix").field(&&*self.prefix).finish()
    }
}

/// Puts an [`ObjectPrefix`] in each tenant's context. Created by [`ObjectPrefix::bootstrapper`].
#[derive(Debug)]
pub struct ObjectPrefixBootstrapper {
    base: Box<str>,
}

impl Bootstrapper for ObjectPrefixBootstrapper {
    async fn bootstrap(&self, ctx: &mut ContextBuilder) -> Result<(), BoxError> {
        ctx.insert(ObjectPrefix {
            prefix: format!("{}/{}/", self.base, ctx.id()).into(),
        });
        Ok(())
    }
}

/// The current tenant's directory on the local filesystem: `{root}/{tenant}`.
///
/// [`path`](Self::path) only builds paths below it: absolute paths and `..` are refused. It can't
/// see symbolic links, though: don't let tenants create them in their directory.
///
/// The directory isn't created; `std::fs::create_dir_all(dir.root())` when you first need it.
#[derive(Clone, PartialEq, Eq, Hash)]
pub struct TenantDir {
    root: Arc<Path>,
}

impl TenantDir {
    /// A bootstrapper that puts the tenant's directory, below `root`, in its context.
    pub fn bootstrapper(root: impl Into<PathBuf>) -> TenantDirBootstrapper {
        TenantDirBootstrapper { root: root.into() }
    }

    /// The current tenant's directory.
    ///
    /// # Errors
    ///
    /// [`TenancyError::NoTenant`] outside a tenant scope, and
    /// [`TenancyError::MissingResource`] if the bootstrapper isn't registered.
    pub fn current() -> Result<Self, TenancyError> {
        crate::current()?.get::<Self>().cloned()
    }

    /// The tenant's directory.
    #[must_use]
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// `relative` below the tenant's directory.
    ///
    /// # Errors
    ///
    /// If `relative` is empty or absolute, or has a `..` or prefix component.
    pub fn path(&self, relative: impl AsRef<Path>) -> Result<PathBuf, InvalidName> {
        let relative = relative.as_ref();
        let mut path = self.root.to_path_buf();
        let mut any = false;
        for component in relative.components() {
            match component {
                Component::Normal(part) => {
                    path.push(part);
                    any = true;
                }
                Component::CurDir => {}
                Component::ParentDir => {
                    return Err(InvalidName::new("relative path", "contains `..`"));
                }
                Component::RootDir | Component::Prefix(_) => {
                    return Err(InvalidName::new("relative path", "is absolute"));
                }
            }
        }
        if any {
            Ok(path)
        } else {
            Err(InvalidName::new("relative path", "empty"))
        }
    }
}

impl fmt::Debug for TenantDir {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TenantDir").field(&self.root).finish()
    }
}

/// Puts a [`TenantDir`] in each tenant's context. Created by [`TenantDir::bootstrapper`].
#[derive(Debug)]
pub struct TenantDirBootstrapper {
    root: PathBuf,
}

impl Bootstrapper for TenantDirBootstrapper {
    async fn bootstrap(&self, ctx: &mut ContextBuilder) -> Result<(), BoxError> {
        ctx.insert(TenantDir {
            root: self.root.join(ctx.id().as_str()).into(),
        });
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;
    use crate::{InMemoryStore, Tenancy, TenantId};

    #[derive(Clone)]
    struct Hotel {
        id: TenantId,
        epoch: u64,
    }
    impl Tenant for Hotel {
        fn id(&self) -> &TenantId {
            &self.id
        }
    }

    #[derive(Clone)]
    struct Other {
        id: TenantId,
    }
    impl Tenant for Other {
        fn id(&self) -> &TenantId {
            &self.id
        }
    }

    fn hotel(id: &str, epoch: u64) -> Hotel {
        Hotel {
            id: id.parse().unwrap(),
            epoch,
        }
    }

    #[tokio::test]
    async fn every_prefix_is_built_from_the_tenant() {
        let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
            .bootstrapper(
                KeyPrefix::bootstrapper("cache")
                    .unwrap()
                    .epoch(|h: &Hotel| h.epoch),
            )
            .bootstrapper(ObjectPrefix::bootstrapper("uploads/tenants").unwrap())
            .bootstrapper(TenantDir::bootstrapper("/var/data"))
            .build();
        tenancy
            .run(hotel("acme", 3), async {
                let keys = KeyPrefix::current().unwrap();
                assert_eq!(keys.key("rooms"), "cache:acme:3:rooms");
                assert_eq!(keys.pattern(), "cache:acme:3:*");
                assert_eq!(keys.strip("cache:acme:3:rooms"), Some("rooms"));
                assert_eq!(keys.strip("cache:acme:2:rooms"), None);
                assert_eq!(keys.strip("cache:acme-2:3:rooms"), None);

                let objects = ObjectPrefix::current().unwrap();
                assert_eq!(
                    objects.key("invoices/01.pdf").unwrap(),
                    "uploads/tenants/acme/invoices/01.pdf"
                );

                let dir = TenantDir::current().unwrap();
                assert_eq!(dir.root(), Path::new("/var/data/acme"));
                assert_eq!(
                    dir.path("a/./b.txt").unwrap(),
                    Path::new("/var/data/acme/a/b.txt")
                );
            })
            .await
            .unwrap();
        // A new epoch is a fresh keyspace.
        tenancy
            .run(hotel("acme", 4), async {
                assert_eq!(KeyPrefix::current().unwrap().as_str(), "cache:acme:4:");
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn without_an_epoch_the_prefix_is_namespace_and_tenant() {
        let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
            .bootstrapper(KeyPrefix::bootstrapper("sessions").unwrap())
            .build();
        tenancy
            .run(hotel("acme", 9), async {
                assert_eq!(KeyPrefix::current().unwrap().as_str(), "sessions:acme:");
            })
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn an_epoch_for_another_tenant_type_fails_initialization() {
        let tenancy = Tenancy::builder(InMemoryStore::<Other>::new())
            .bootstrapper(
                KeyPrefix::bootstrapper("cache")
                    .unwrap()
                    .epoch(|h: &Hotel| h.epoch),
            )
            .build();
        let other = Other {
            id: "acme".parse().unwrap(),
        };
        assert!(tenancy.run(other, async {}).await.is_err());
    }

    #[test]
    fn nothing_climbs_out_of_the_prefix() {
        let objects = ObjectPrefix {
            prefix: "tenants/acme/".into(),
        };
        for bad in [
            "",
            "../globex/x",
            "a/../../globex",
            "/abs",
            "a//b",
            "a/",
            ".",
            "a\\..\\b",
            "a\0b",
        ] {
            assert!(objects.key(bad).is_err(), "{bad:?}");
        }

        let dir = TenantDir {
            root: Path::new("/var/data/acme").into(),
        };
        for bad in ["", ".", "../globex", "a/../../globex", "/etc/passwd"] {
            assert!(dir.path(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn namespaces_and_bases_are_validated() {
        for bad in ["", "Cache", "a:b", "a b", ":", "-x"] {
            assert!(KeyPrefix::bootstrapper(bad).is_err(), "{bad:?}");
        }
        assert!(KeyPrefix::bootstrapper("app.cache-v2").is_ok());
        for bad in ["", "/tenants", "tenants/", "../x"] {
            assert!(ObjectPrefix::bootstrapper(bad).is_err(), "{bad:?}");
        }
    }
}
