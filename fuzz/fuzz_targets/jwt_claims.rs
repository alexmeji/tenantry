//! `JwtVerifier` never panics on a correctly signed token with arbitrary claims, and returns a
//! tenant only for a valid id in the configured claim.

#![no_main]

use std::time::{SystemTime, UNIX_EPOCH};

use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
use libfuzzer_sys::fuzz_target;
use serde_json::{Map, Value};
use tenantry::TenantId;
use tenantry::resolve::http::TokenVerifier as _;
use tenantry::resolve::jwt::JwtVerifier;

const SECRET: &[u8] = b"fuzzing secret, at least thirty-two bytes";

fuzz_target!(|input: &str| {
    // Arbitrary JSON claims, or an arbitrary string as the tenant claim.
    let mut claims = match serde_json::from_str::<Value>(input) {
        Ok(Value::Object(map)) => map,
        _ => {
            let mut map = Map::new();
            map.insert("tenant_id".into(), Value::String(input.to_owned()));
            map
        }
    };
    let exp = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs() + 600;
    claims.insert("exp".into(), exp.into());
    let expected = claims.get("tenant_id").cloned();

    let token = jsonwebtoken::encode(
        &Header::new(Algorithm::HS256),
        &claims,
        &EncodingKey::from_secret(SECRET).unwrap(),
    )
    .unwrap();
    let verifier = JwtVerifier::new(
        DecodingKey::from_secret(SECRET).unwrap(),
        Validation::new(Algorithm::HS256),
    );
    let rt = tokio::runtime::Builder::new_current_thread().build().unwrap();
    match rt.block_on(verifier.tenant_of(&token)) {
        Ok(Some(id)) => {
            assert_eq!(expected, Some(Value::String(id.as_str().to_owned())));
            assert!(TenantId::new(id.as_str()).is_ok());
        }
        Ok(None) => assert!(matches!(expected, None | Some(Value::Null))),
        Err(_) => {}
    }
});
