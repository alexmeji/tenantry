//! `TenantId::new` accepts exactly `[a-z0-9][a-z0-9_-]{0,62}`, and what it accepts round-trips.

#![no_main]

use libfuzzer_sys::fuzz_target;
use tenantry::TenantId;

fn valid(s: &str) -> bool {
    let b = s.as_bytes();
    !b.is_empty()
        && b.len() <= 63
        && (b[0].is_ascii_lowercase() || b[0].is_ascii_digit())
        && b.iter()
            .all(|&c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'_' || c == b'-')
}

fuzz_target!(|input: &str| {
    match TenantId::new(input) {
        Ok(id) => {
            assert!(valid(input), "accepted {input:?}");
            assert_eq!(id.as_str(), input);
            assert_eq!(id.to_string(), input);
            assert_eq!(input.parse::<TenantId>().unwrap(), id);
            let json = serde_json::to_string(&id).unwrap();
            assert_eq!(serde_json::from_str::<TenantId>(&json).unwrap(), id);
        }
        Err(_) => {
            assert!(!valid(input), "rejected {input:?}");
            // Deserializing validates too.
            let json = serde_json::to_string(input).unwrap();
            assert!(serde_json::from_str::<TenantId>(&json).is_err());
        }
    }
});
