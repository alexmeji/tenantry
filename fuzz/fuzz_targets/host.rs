//! `HostSource::host` never panics, and any host it returns is normalized: lowercase letters,
//! digits, `-` and `.`, no empty label, no port, not an IP literal.

#![no_main]

use arbitrary::Arbitrary;
use http::request::Parts;
use libfuzzer_sys::fuzz_target;
use tenantry::resolve::http::HostSource;

#[derive(Debug, Arbitrary)]
pub struct Request {
    pub uri: String,
    pub host: Vec<Vec<u8>>,
    pub forwarded: Vec<Vec<u8>>,
}

/// Builds the request head, or `None` if `http` itself refuses the input.
pub fn parts(req: &Request) -> Option<Parts> {
    let mut builder = http::Request::builder().uri(req.uri.as_str());
    for value in &req.host {
        builder = builder.header(http::header::HOST, http::HeaderValue::from_bytes(value).ok()?);
    }
    for value in &req.forwarded {
        builder = builder.header("x-forwarded-host", http::HeaderValue::from_bytes(value).ok()?);
    }
    Some(builder.body(()).ok()?.into_parts().0)
}

fuzz_target!(|req: Request| {
    let Some(parts) = parts(&req) else { return };
    for source in [HostSource::Direct, HostSource::TrustedProxy] {
        if let Ok(Some(host)) = source.host(&parts) {
            assert!(!host.is_empty());
            assert!(
                host.bytes()
                    .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-' || b == b'.'),
                "{host:?}"
            );
            assert!(!host.split('.').any(str::is_empty), "{host:?}");
            assert!(!host.bytes().all(|b| b.is_ascii_digit() || b == b'.'), "{host:?}");
        }
    }
    // Without the opt-in, a forwarded host is never read.
    if req.forwarded.is_empty() {
        return;
    }
    let mut without = parts.clone();
    without.headers.remove("x-forwarded-host");
    assert_eq!(
        format!("{:?}", HostSource::Direct.host(&parts)),
        format!("{:?}", HostSource::Direct.host(&without))
    );
});
