//! The validated tenant identifier.

use std::borrow::Borrow;
use std::fmt;
use std::str::FromStr;
use std::sync::Arc;

/// Maximum length of a [`TenantId`], in bytes.
///
/// 63 is PostgreSQL's identifier limit (`NAMEDATALEN - 1`) and the DNS label limit, so an id
/// always fits in a database name or a subdomain once a short prefix is accounted for by the
/// integration that builds the name.
pub const MAX_LEN: usize = 63;

/// A validated tenant identifier.
///
/// A `TenantId` matches `[a-z0-9][a-z0-9_-]{0,62}`: lowercase ASCII letters, digits, `_` and `-`,
/// starting with a letter or digit, at most [`MAX_LEN`] bytes.
///
/// The id ends up in database names, cache keys, log fields and job payloads. Validating it once,
/// at construction, means every one of those uses can rely on it being safe: a `TenantId` can
/// never carry a quote, a space, a dot or a slash.
///
/// Cloning is cheap: the string lives behind an [`Arc`].
///
/// ```
/// use tenantry::TenantId;
///
/// let id: TenantId = "acme-hotels".parse()?;
/// assert_eq!(id.as_str(), "acme-hotels");
///
/// assert!(TenantId::new("Acme").is_err()); // uppercase
/// assert!(TenantId::new("a;drop").is_err()); // punctuation
/// # Ok::<(), tenantry::InvalidTenantId>(())
/// ```
#[derive(Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TenantId(Arc<str>);

impl TenantId {
    /// Validates `s` and returns it as a `TenantId`.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidTenantId`] if `s` is empty, longer than [`MAX_LEN`] bytes, or contains a
    /// character outside `[a-z0-9_-]`, or starts with `_` or `-`.
    pub fn new(s: impl AsRef<str>) -> Result<Self, InvalidTenantId> {
        let s = s.as_ref();
        validate(s)?;
        Ok(Self(Arc::from(s)))
    }

    /// Returns the id as a string slice.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

fn validate(s: &str) -> Result<(), InvalidTenantId> {
    let reason = if s.is_empty() {
        InvalidReason::Empty
    } else if s.len() > MAX_LEN {
        InvalidReason::TooLong
    } else if !s
        .bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_' || b == b'-')
    {
        InvalidReason::Character
    } else if s.starts_with(['_', '-']) {
        InvalidReason::Start
    } else {
        return Ok(());
    };
    Err(InvalidTenantId { reason })
}

impl FromStr for TenantId {
    type Err = InvalidTenantId;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::new(s)
    }
}

impl TryFrom<String> for TenantId {
    type Error = InvalidTenantId;

    fn try_from(s: String) -> Result<Self, Self::Error> {
        validate(&s)?;
        Ok(Self(Arc::from(s)))
    }
}

impl TryFrom<&str> for TenantId {
    type Error = InvalidTenantId;

    fn try_from(s: &str) -> Result<Self, Self::Error> {
        Self::new(s)
    }
}

impl From<u64> for TenantId {
    fn from(n: u64) -> Self {
        // Digits always pass validation.
        Self(Arc::from(n.to_string()))
    }
}

impl AsRef<str> for TenantId {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for TenantId {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl fmt::Display for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for TenantId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("TenantId").field(&&*self.0).finish()
    }
}

/// The error returned when a string is not a valid [`TenantId`].
///
/// The rejected input is deliberately not included: it comes from untrusted sources (hostnames,
/// headers) and should not be echoed into logs or responses.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid tenant id: {reason}")]
pub struct InvalidTenantId {
    reason: InvalidReason,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InvalidReason {
    Empty,
    TooLong,
    Character,
    Start,
}

impl fmt::Display for InvalidReason {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Self::Empty => "empty",
            Self::TooLong => "longer than 63 bytes",
            Self::Character => "only lowercase ascii letters, digits, '_' and '-' are allowed",
            Self::Start => "must start with a letter or a digit",
        })
    }
}

#[cfg(feature = "serde")]
impl serde::Serialize for TenantId {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

/// Deserializing validates, exactly like [`TenantId::new`]: an id read from a database or a
/// payload gets no shortcut around the rules.
#[cfg(feature = "serde")]
impl<'de> serde::Deserialize<'de> for TenantId {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let s = String::deserialize(deserializer)?;
        Self::try_from(s).map_err(serde::de::Error::custom)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn accepts_valid_ids() {
        for s in ["a", "0", "acme", "acme-hotels", "tenant_42", "9f1c2b7e-0a"] {
            assert!(TenantId::new(s).is_ok(), "{s} should be valid");
        }
        assert!(TenantId::new("a".repeat(MAX_LEN)).is_ok());
    }

    #[test]
    fn rejects_invalid_ids() {
        let too_long = "a".repeat(MAX_LEN + 1);
        for s in [
            "",
            "Acme",
            "acme hotels",
            "acme.hotels",
            "acme/x",
            "a\"b",
            "a'b",
            "a;b",
            "-acme",
            "_acme",
            "ácme",
            too_long.as_str(),
        ] {
            assert!(TenantId::new(s).is_err(), "{s:?} should be invalid");
        }
    }

    #[test]
    fn error_does_not_echo_input() {
        let err = TenantId::new("Evil'; DROP DATABASE x; --").unwrap_err();
        assert!(!err.to_string().contains("DROP"));
    }

    #[test]
    fn conversions() {
        assert_eq!(TenantId::from(42_u64).as_str(), "42");
        assert_eq!(TenantId::try_from(String::from("x")).unwrap().as_str(), "x");
        assert_eq!(format!("{}", TenantId::new("x").unwrap()), "x");
    }
}
