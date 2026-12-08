//! [`JwtVerifier`]: a ready-made [`TokenVerifier`] for JSON Web Tokens, on
//! [`jsonwebtoken`](https://docs.rs/jsonwebtoken).

use std::fmt;

pub use jsonwebtoken;
use jsonwebtoken::{DecodingKey, Validation};
use serde_json::{Map, Value};

use crate::TenantId;
use crate::error::BoxError;
use crate::resolve::http::TokenVerifier;

/// Verifies a JWT and reads the tenant from one of its claims (`tenant_id` by default).
///
/// Use it with [`BearerTokenResolver`](crate::resolve::http::BearerTokenResolver).
///
/// ```
/// use tenantry::resolve::jwt::JwtVerifier;
/// use tenantry::resolve::jwt::jsonwebtoken::{Algorithm, DecodingKey, Validation};
///
/// # fn main() -> Result<(), Box<dyn std::error::Error>> {
/// let secret = std::env::var("JWT_SECRET").unwrap_or_else(|_| "x".repeat(32));
/// let mut validation = Validation::new(Algorithm::HS256);
/// validation.set_issuer(&["https://auth.example.com"]);
/// validation.set_audience(&["bookings-api"]);
/// let verifier = JwtVerifier::new(DecodingKey::from_secret(secret.as_bytes())?, validation)
///     .claim("org");
/// # Ok(()) }
/// ```
///
/// # What is checked
///
/// Everything `jsonwebtoken` checks with your [`Validation`]: the signature, with only the
/// algorithms it lists (so an attacker can't switch algorithm), and by default `exp`, with
/// `nbf`, `iss` and `aud` when you set them. **Set the issuer and the audience**: without them,
/// a token your identity provider issued for another application is accepted too.
///
/// Then the claim: a missing or `null` claim means the token carries no tenant (the resolver
/// skips); a string must be a valid [`TenantId`]; anything else is an error.
///
/// # Crypto backend
///
/// `jsonwebtoken` needs exactly one crypto backend, which this crate doesn't choose. Enable one
/// in your own manifest, or verification panics:
///
/// ```toml
/// jsonwebtoken = { version = "12", default-features = false, features = ["use_pem", "aws_lc_rs"] }
/// ```
///
/// `aws_lc_rs` is the safer choice for RSA keys: the `rust_crypto` backend uses the `rsa` crate,
/// which has an open timing advisory (RUSTSEC-2023-0071) on private-key operations. Verifying
/// only uses public keys.
pub struct JwtVerifier {
    key: DecodingKey,
    validation: Validation,
    claim: String,
}

impl JwtVerifier {
    /// Verifies tokens with `key` and `validation`, and reads the tenant from `tenant_id`.
    #[must_use]
    pub fn new(key: DecodingKey, validation: Validation) -> Self {
        Self {
            key,
            validation,
            claim: String::from("tenant_id"),
        }
    }

    /// The claim that holds the tenant id (default `tenant_id`).
    #[must_use]
    pub fn claim(mut self, name: impl Into<String>) -> Self {
        self.claim = name.into();
        self
    }
}

impl fmt::Debug for JwtVerifier {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // No key material.
        f.debug_struct("JwtVerifier")
            .field("algorithms", &self.validation.algorithms)
            .field("claim", &self.claim)
            .finish_non_exhaustive()
    }
}

impl TokenVerifier for JwtVerifier {
    async fn tenant_of(&self, token: &str) -> Result<Option<TenantId>, BoxError> {
        let data = jsonwebtoken::decode::<Map<String, Value>>(token, &self.key, &self.validation)?;
        match data.claims.get(&self.claim) {
            None | Some(Value::Null) => Ok(None),
            Some(Value::String(id)) => Ok(Some(TenantId::new(id.as_str())?)),
            Some(_) => Err(format!("the `{}` claim is not a string", self.claim).into()),
        }
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::time::{SystemTime, UNIX_EPOCH};

    use jsonwebtoken::{Algorithm, EncodingKey, Header};
    use serde_json::json;

    use super::*;

    const SECRET: &[u8] = b"test secret, at least thirty-two bytes long";

    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    fn token(claims: &Value, secret: &[u8]) -> String {
        jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            claims,
            &EncodingKey::from_secret(secret).unwrap(),
        )
        .unwrap()
    }

    fn verifier() -> JwtVerifier {
        let mut validation = Validation::new(Algorithm::HS256);
        validation.set_issuer(&["https://auth.example.com"]);
        validation.set_audience(&["bookings"]);
        JwtVerifier::new(DecodingKey::from_secret(SECRET).unwrap(), validation)
    }

    fn claims(extra: Value) -> Value {
        let mut base = json!({
            "iss": "https://auth.example.com",
            "aud": "bookings",
            "exp": now() + 600,
        });
        base.as_object_mut()
            .unwrap()
            .extend(extra.as_object().unwrap().clone());
        base
    }

    #[tokio::test]
    async fn reads_the_tenant_claim() {
        let t = token(&claims(json!({"tenant_id": "acme"})), SECRET);
        assert_eq!(
            verifier().tenant_of(&t).await.unwrap(),
            Some(TenantId::new("acme").unwrap())
        );
        let t = token(&claims(json!({"org": "globex"})), SECRET);
        assert_eq!(
            verifier().claim("org").tenant_of(&t).await.unwrap(),
            Some(TenantId::new("globex").unwrap())
        );
    }

    #[tokio::test]
    async fn a_token_without_a_tenant_carries_none() {
        let t = token(&claims(json!({})), SECRET);
        assert_eq!(verifier().tenant_of(&t).await.unwrap(), None);
        let t = token(&claims(json!({"tenant_id": null})), SECRET);
        assert_eq!(verifier().tenant_of(&t).await.unwrap(), None);
    }

    #[tokio::test]
    async fn bad_tokens_are_refused() {
        let v = verifier();
        let good = claims(json!({"tenant_id": "acme"}));
        // Wrong key.
        assert!(
            v.tenant_of(&token(&good, b"another secret, also thirty-two bytes"))
                .await
                .is_err()
        );
        // Expired.
        let mut expired = good.clone();
        expired["exp"] = json!(now() - 600);
        assert!(v.tenant_of(&token(&expired, SECRET)).await.is_err());
        // Issued by someone else, or for another audience.
        let mut other_issuer = good.clone();
        other_issuer["iss"] = json!("https://evil.example.com");
        assert!(v.tenant_of(&token(&other_issuer, SECRET)).await.is_err());
        let mut other_audience = good.clone();
        other_audience["aud"] = json!("billing");
        assert!(v.tenant_of(&token(&other_audience, SECRET)).await.is_err());
        // An unsigned token.
        let unsigned = format!(
            "{}.{}.",
            "eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0",
            token(&good, SECRET).split('.').nth(1).unwrap()
        );
        assert!(v.tenant_of(&unsigned).await.is_err());
        // A claim that isn't a valid tenant id, or isn't a string.
        let t = token(&claims(json!({"tenant_id": "Not Valid"})), SECRET);
        assert!(v.tenant_of(&t).await.is_err());
        let t = token(&claims(json!({"tenant_id": 42})), SECRET);
        assert!(v.tenant_of(&t).await.is_err());
    }

    #[test]
    fn debug_shows_no_key() {
        let debug = format!("{:?}", verifier());
        assert!(
            debug.contains("HS256") && !debug.contains("secret"),
            "{debug}"
        );
    }
}
