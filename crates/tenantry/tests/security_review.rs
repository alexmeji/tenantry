//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.
//! Tests named `sound_*` record behaviour that was probed and held.

#![allow(deprecated)]
#![allow(clippy::unwrap_used, clippy::panic, missing_docs)]

mod common;

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use common::{EventLog, Recording, Trace, hotel, id, store};
use tenantry::{
    Bootstrapper, BoxError, ContextBuilder, Listener, Tenancy, TenancyEvent, TenantContext,
    TenantStore as _,
};

// ---------------------------------------------------------------------------------------------
// F1. `for_each_tenant().each(..)` is documented as "there is no tenant scope", but since the
// spawner change (`spawn_task` copies `Scope::current()`), work for tenant B runs with the
// CALLER's tenant as `current()`.
// ---------------------------------------------------------------------------------------------
#[tokio::test]
async fn f1_fleet_each_has_no_tenant_scope_even_when_called_inside_one() {
    let tenancy = Tenancy::builder(store(&["acme", "globex"])).build();

    let seen = tenancy
        .run(hotel("acme"), {
            let tenancy = tenancy.clone();
            async move {
                let report = tenancy
                    .for_each_tenant()
                    .only([id("globex")])
                    .each(|tenant| async move {
                        // Work for `globex`. Anything reading `current()` here (a TenantDb, a
                        // KeyPrefix, a TenantDir...) gets what this returns.
                        let current = tenantry::current().map(|c| c.id().to_string()).ok();
                        Ok::<_, BoxError>((tenant.id.to_string(), current))
                    })
                    .await;
                report
                    .succeeded()
                    .map(|(_, v)| v.clone())
                    .collect::<Vec<_>>()
            }
        })
        .await
        .unwrap();

    assert_eq!(
        seen,
        vec![(String::from("globex"), None)],
        "work for `globex` ran with another tenant as tenantry::current()"
    );
}

// ---------------------------------------------------------------------------------------------
// F2. A spawner that returns a JoinHandle which completes without having run the task to the end
// (a shutdown `select!`, a timeout, a framework that refuses work) makes `create` panic on
// `expect("a task that finished stored its output")` instead of returning an error.
// ---------------------------------------------------------------------------------------------
#[tokio::test]
async fn f2_a_spawner_that_does_not_finish_the_task_is_an_error_not_a_panic() {
    let tenancy = Tenancy::builder(store(&[]))
        // A "graceful shutdown" spawner: gives the task 10 ms, then drops it.
        .spawner(|task| {
            tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_millis(10), task).await;
            })
        })
        .listener(Slow)
        .build();

    let create = {
        let tenancy = tenancy.clone();
        tokio::spawn(async move { tenancy.create(hotel("acme")).await })
    };
    let joined = create.await;

    // What is left behind: the tenant is stored although its `Created` listeners never finished.
    let stored = tenancy.store().find(&id("acme")).await.unwrap().is_some();

    assert!(
        joined.is_ok(),
        "Tenancy::create panicked: {:?} (tenant left in the store: {stored})",
        joined.err().map(|e| e.to_string())
    );
}

struct Slow;
impl Listener for Slow {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        if event.name() == "created" {
            tokio::time::sleep(Duration::from_secs(3600)).await;
        }
        Ok(())
    }
}

#[tokio::test]
async fn f2b_the_same_spawner_panics_a_whole_fleet_run() {
    let tenancy = Tenancy::builder(store(&["acme", "globex"]))
        .spawner(|task| {
            tokio::spawn(async move {
                let _ = tokio::time::timeout(Duration::from_millis(10), task).await;
            })
        })
        .build();

    let run = tokio::spawn(async move {
        tenancy
            .for_each_tenant()
            .continue_on_error()
            .each(|_| async {
                tokio::time::sleep(Duration::from_secs(3600)).await;
                Ok::<_, BoxError>(())
            })
            .await
            .failed()
            .count()
    });
    let joined = run.await;
    assert!(
        joined.is_ok(),
        "the fleet run panicked instead of reporting two failed tenants"
    );
}

// ---------------------------------------------------------------------------------------------
// F3. State left behind by `initialize`/`end` when something panics or the request is cancelled.
// ---------------------------------------------------------------------------------------------

/// A bootstrapper that never finishes (a pool waiting for a slot, a slow connect).
struct Hang;
impl Bootstrapper for Hang {
    async fn bootstrap(&self, _: &mut ContextBuilder) -> Result<(), BoxError> {
        std::future::pending().await
    }
}

#[tokio::test]
async fn f3a_cancelling_during_initialize_reverts_the_bootstrappers_that_ran() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(Recording {
            name: "first",
            trace: trace.clone(),
            fail: false,
        })
        .bootstrapper(Hang)
        .build();

    // The client disconnects (or a timeout layer fires) while the second bootstrapper waits.
    let _ = tokio::time::timeout(
        Duration::from_millis(20),
        tenancy.run(hotel("acme"), async {}),
    )
    .await;
    tokio::time::sleep(Duration::from_millis(50)).await;

    assert!(
        trace.entries().contains(&String::from("revert first acme")),
        "`first` bootstrapped and was never reverted: {:?}",
        trace.entries()
    );
}

struct PanicOn(&'static str);
impl Listener for PanicOn {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        assert!(event.name() != self.0, "listener bug on {}", self.0);
        Ok(())
    }
}

async fn run_with_panicking_listener(on: &'static str) -> Vec<String> {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(Recording {
            name: "first",
            trace: trace.clone(),
            fail: false,
        })
        .listener(PanicOn(on))
        .listener(EventLog {
            trace: trace.clone(),
            reject: &[],
        })
        .build();
    let _ = tokio::spawn(async move { tenancy.run(hotel("acme"), async {}).await }).await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    trace.entries()
}

#[tokio::test]
async fn f3b_a_panicking_initialized_listener_does_not_leave_bootstrappers_unreverted() {
    let entries = run_with_panicking_listener("initialized").await;
    assert!(
        entries.contains(&String::from("revert first acme")),
        "{entries:?}"
    );
}

#[tokio::test]
async fn f3c_a_panicking_ending_listener_does_not_leave_bootstrappers_unreverted() {
    let entries = run_with_panicking_listener("ending").await;
    assert!(
        entries.contains(&String::from("revert first acme")),
        "{entries:?}"
    );
}

// ---------------------------------------------------------------------------------------------
// Probed and sound.
// ---------------------------------------------------------------------------------------------

/// A user spawner can't run the task outside the tenant scope: the scope is wrapped around the
/// future before the spawner sees it.
#[tokio::test]
async fn sound_spawner_keeps_the_callers_scope_and_runs_once() {
    let calls = Arc::new(AtomicUsize::new(0));
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    struct See(Arc<std::sync::Mutex<Vec<String>>>);
    impl Listener for See {
        async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
            if event.name() == "created" {
                self.0.lock().unwrap().push(format!(
                    "{:?}",
                    tenantry::current().map(|c| c.id().to_string())
                ));
            }
            Ok(())
        }
    }
    let tenancy = Tenancy::builder(store(&["acme"]))
        .spawner({
            let calls = Arc::clone(&calls);
            move |task| {
                calls.fetch_add(1, Ordering::SeqCst);
                // Spawned from a thread with no tenant at all.
                std::thread::scope(|s| {
                    let handle = tokio::runtime::Handle::current();
                    s.spawn(move || handle.spawn(task)).join().unwrap()
                })
            }
        })
        .listener(See(Arc::clone(&seen)))
        .build();

    // Outside any scope: the listener has no tenant.
    tenancy.create(hotel("one")).await.unwrap();
    // Inside tenant `acme`: the `Created` listener of the NEW tenant `two` must not see `acme`.
    tenancy
        .run(hotel("acme"), tenancy.create(hotel("two")))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 2);
    assert_eq!(
        *seen.lock().unwrap(),
        vec![String::from("Err(NoTenant)"), String::from("Err(NoTenant)")]
    );
}

/// A scope doesn't outlive its future, and a plain `tokio::spawn` from inside it has no tenant.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn sound_scopes_do_not_leak_between_tasks() {
    let tenancy = Tenancy::builder(store(&["acme", "globex"])).build();
    let mut set = tokio::task::JoinSet::new();
    for i in 0..200 {
        let tenancy = tenancy.clone();
        let name = if i % 2 == 0 { "acme" } else { "globex" };
        set.spawn(async move {
            tenancy
                .run(hotel(name), async move {
                    for _ in 0..20 {
                        tokio::task::yield_now().await;
                        assert_eq!(tenantry::current().unwrap().id().as_str(), name);
                    }
                    let raw = tokio::spawn(async { tenantry::current().is_err() });
                    assert!(raw.await.unwrap());
                })
                .await
                .unwrap();
            assert!(tenantry::current().is_err());
        });
    }
    while let Some(r) = set.join_next().await {
        r.unwrap();
    }
}

/// `TenantContext` clones keep working after `end`: by design (response bodies), checked that the
/// library never hands one out across requests.
#[tokio::test]
async fn sound_panic_in_the_scoped_future_ends_tenancy() {
    let trace = Trace::default();
    let tenancy = Tenancy::builder(store(&["acme"]))
        .bootstrapper(Recording {
            name: "first",
            trace: trace.clone(),
            fail: false,
        })
        .build();
    let t = tenancy.clone();
    let joined = tokio::spawn(async move {
        t.run(hotel("acme"), async {
            panic!("handler bug");
        })
        .await
    })
    .await;
    assert!(joined.is_err());
    assert!(trace.entries().contains(&String::from("revert first acme")));
    let _: Option<TenantContext> = tenantry::try_current();
}

#[cfg(feature = "http")]
mod http_probes {
    use super::common::{Hotel, id, store};
    use http::request::Parts;
    use tenantry::resolve::http::{
        DomainResolver, HeaderResolver, HostSource, PathResolver, SubdomainResolver,
    };
    use tenantry::resolve::{Resolution, ResolveError, ResolverExt as _, TenantResolver, Trust};

    fn parts(uri: &str, headers: &[(&str, &[u8])]) -> Parts {
        let mut req = http::Request::builder().uri(uri);
        for (k, v) in headers {
            req = req.header(*k, *v);
        }
        req.body(()).unwrap().into_parts().0
    }

    async fn who<R: TenantResolver<Parts, Tenant = Hotel>>(r: &R, p: &Parts) -> String {
        match r.resolve(p).await {
            Ok(Resolution::Found(f)) => format!("found {} {:?}", f.tenant.id, f.trust),
            Ok(Resolution::Skip) => String::from("skip"),
            Err(ResolveError::NotFound) => String::from("not-found"),
            Err(e) => format!("err {e}"),
        }
    }

    #[tokio::test]
    async fn sound_host_confusion_probes() {
        let s = store(&["acme", "globex", "www", "123"]);
        s.add_domain("shop.test", id("globex"));
        let r = DomainResolver::new(s.clone()).or(SubdomainResolver::new(s, ["example.com"]));
        let host = |h: &'static [u8]| parts("/", &[("host", h)]);

        for (h, want) in [
            (&b"acme.example.com"[..], "found acme Routing"),
            (b"ACME.EXAMPLE.COM.:8443", "found acme Routing"),
            (b"acme.example.com:", "found acme Routing"),
            (b"123.example.com", "found 123 Routing"),
            (b"SHOP.test", "found globex Routing"),
            // Never a tenant.
            (b"example.com", "skip"),
            (b"www.example.com", "skip"),
            (b"evilexample.com", "skip"),
            (b"acme.example.com.evil.test", "skip"),
            (b"127.0.0.1", "skip"),
            (b"[::1]:80", "skip"),
            (b"", "skip"),
            (b"nobody.example.com", "not-found"),
        ] {
            assert_eq!(
                who(&r, &host(h)).await,
                want,
                "{:?}",
                String::from_utf8_lossy(h)
            );
        }
        for h in [
            &b"acme.globex.example.com"[..],
            b"acme.example.com..",
            b"acme..example.com",
            b".example.com",
            b"acme.example.com:80:80",
            b"acme.example.com:8o",
            b"user@acme.example.com",
            b"acme.example.com/x",
            b"acme.example.com, globex.example.com",
            b"acme_.example.com",
            b"acme\texample.com",
            b"-acme.example.com",
            b"acm\xc3\xa9.example.com",
            b"acme%2eexample.com",
        ] {
            let got = who(&r, &host(h)).await;
            assert!(
                got.starts_with("err"),
                "{:?} -> {got}",
                String::from_utf8_lossy(h)
            );
        }

        // Two Host headers; Host against the request target; userinfo in the target.
        let dup = parts(
            "/",
            &[
                ("host", b"acme.example.com"),
                ("host", b"globex.example.com"),
            ],
        );
        assert!(who(&r, &dup).await.starts_with("err"));
        let target = parts(
            "http://globex.example.com/",
            &[("host", b"acme.example.com")],
        );
        assert!(who(&r, &target).await.starts_with("err"));
        let userinfo = parts("http://acme.example.com@globex.example.com/", &[]);
        assert_eq!(who(&r, &userinfo).await, "found globex Routing");

        // X-Forwarded-Host is ignored unless opted in.
        let fwd = parts(
            "/",
            &[
                ("host", b"acme.example.com"),
                ("x-forwarded-host", b"globex.example.com"),
            ],
        );
        assert_eq!(who(&r, &fwd).await, "found acme Routing");
        assert_eq!(
            HostSource::TrustedProxy.host(&fwd).unwrap().as_deref(),
            Some("globex.example.com")
        );
    }

    #[tokio::test]
    async fn sound_path_and_header_probes() {
        let s = store(&["acme", "globex"]);
        let path = PathResolver::new(s.clone(), "/t/{tenant}");
        for (uri, want) in [
            ("/t/acme/rooms", "found acme Untrusted"),
            ("/t/acme", "found acme Untrusted"),
            ("/t//acme", "found acme Untrusted"),
            ("/x/acme", "skip"),
            ("/t", "skip"),
            ("/t/nobody", "not-found"),
        ] {
            assert_eq!(who(&path, &parts(uri, &[])).await, want, "{uri}");
        }
        for uri in [
            "/t/%61cme",
            "/t/acme%2Fglobex",
            "/t/..%2Fglobex",
            "/t/../globex",
            "/t/..",
            "/t/Acme",
            "/t/acme;v=1",
            "/t/acme%00",
        ] {
            let got = who(&path, &parts(uri, &[])).await;
            assert!(got.starts_with("err"), "{uri} -> {got}");
        }

        let header = HeaderResolver::new(s.clone(), "x-tenant");
        let two = parts("/", &[("x-tenant", b"acme"), ("x-tenant", b"globex")]);
        assert!(who(&header, &two).await.starts_with("err"));
        let list = parts("/", &[("x-tenant", b"acme,globex")]);
        assert!(who(&header, &list).await.starts_with("err"));

        // Trust never rises through `or`; a header can't pass for routing.
        let chain = SubdomainResolver::new(s.clone(), ["example.com"]).or(header);
        assert_eq!(chain.trust(), Trust::Untrusted);
        let p = parts("/", &[("host", b"example.com"), ("x-tenant", b"globex")]);
        assert_eq!(who(&chain, &p).await, "found globex Untrusted");
        // ...and a bad subdomain is not rescued by the header.
        let p = parts(
            "/",
            &[("host", b"nobody.example.com"), ("x-tenant", b"globex")],
        );
        assert_eq!(who(&chain, &p).await, "not-found");
    }
}

mod scoped_probes {
    use tenantry::scoped::{KeyPrefix, ObjectPrefix, TenantDir};
    use tenantry::{Tenancy, TenantId};

    use super::common::{hotel, store};

    /// No pair of (tenant, key) from different tenants can produce the same full key, because an
    /// id has no `:` or `/`. Checked over adversarial ids and keys.
    #[tokio::test]
    async fn sound_prefixes_do_not_collide_or_escape() {
        let ids = ["a", "a-b", "a_b", "ab", "b", "a0", "0", "a-", "a--b"];
        let tenancy = Tenancy::builder(store(&ids))
            .bootstrapper(KeyPrefix::bootstrapper("cache").unwrap())
            .bootstrapper(ObjectPrefix::bootstrapper("tenants").unwrap())
            .bootstrapper(TenantDir::bootstrapper("/var/data/tenants"))
            .build();
        let mut prefixes = Vec::new();
        for id in ids {
            let got = tenancy
                .run(hotel(id), async {
                    let dir = TenantDir::current().unwrap();
                    for bad in [
                        "../b/x",
                        "/etc/passwd",
                        "x/../../b",
                        "..",
                        "",
                        "x/..",
                        "./../b",
                    ] {
                        assert!(dir.path(bad).is_err(), "{bad}");
                    }
                    assert!(dir.path("x/./y").unwrap().starts_with(dir.root()));
                    let objects = ObjectPrefix::current().unwrap();
                    for bad in [
                        "../b/x", "/x", "x//y", "x/", "..", ".", "x/../y", "x\\..\\y", "x\0y", "",
                    ] {
                        assert!(objects.key(bad).is_err(), "{bad:?}");
                    }
                    (
                        KeyPrefix::current().unwrap().as_str().to_owned(),
                        objects.as_str().to_owned(),
                    )
                })
                .await
                .unwrap();
            prefixes.push(got);
        }
        for (i, a) in prefixes.iter().enumerate() {
            for (j, b) in prefixes.iter().enumerate() {
                if i != j {
                    assert!(
                        !a.0.starts_with(&b.0) && !a.1.starts_with(&b.1),
                        "{a:?} {b:?}"
                    );
                }
            }
        }
        for bad in [
            "a:b", "a/b", "a.b", "..", "a*", "a?", "a[b]", "A", "a b", "a\n",
        ] {
            assert!(TenantId::new(bad).is_err(), "{bad:?}");
        }
    }
}

#[cfg(feature = "serde")]
mod envelope_probes {
    use tenantry::TenantEnvelope;

    #[test]
    fn sound_envelope_validates_the_tenant_id() {
        for bad in [
            r#"{"tenant":"../globex","job":1}"#,
            r#"{"tenant":"Acme","job":1}"#,
            r#"{"tenant":"","job":1}"#,
            r#"{"tenant":7,"job":1}"#,
            r#"{"tenant":null,"job":1}"#,
            r#"{"tenant":["acme"],"job":1}"#,
            r#"{"job":1}"#,
            r#"{"tenant":"acme","tenant":"globex","job":1}"#,
        ] {
            assert!(
                serde_json::from_str::<TenantEnvelope<u32>>(bad).is_err(),
                "{bad}"
            );
        }
    }
}

#[cfg(feature = "jwt-jsonwebtoken")]
mod jwt_probes {
    use std::time::{SystemTime, UNIX_EPOCH};

    use jsonwebtoken::{Algorithm, DecodingKey, EncodingKey, Header, Validation};
    use serde_json::json;
    use tenantry::resolve::http::TokenVerifier as _;
    use tenantry::resolve::jwt::JwtVerifier;

    const SECRET: &[u8] = b"test secret, at least thirty-two bytes long";

    fn now() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    /// What `JwtVerifier::new(key, Validation::new(alg))` accepts when the application follows
    /// the type signature and not the bold paragraph in the docs.
    #[tokio::test]
    async fn f5_default_validation_accepts_tokens_issued_for_anyone() {
        // `try_new` refuses a validation that would accept a token issued for another
        // application of the same identity provider.
        assert!(
            JwtVerifier::try_new(
                DecodingKey::from_secret(SECRET).unwrap(),
                Validation::new(Algorithm::HS256),
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn sound_jwt_algorithm_and_expiry() {
        let v = JwtVerifier::new(
            DecodingKey::from_secret(SECRET).unwrap(),
            Validation::new(Algorithm::HS256),
        );
        let enc = EncodingKey::from_secret(SECRET).unwrap();
        let claims = json!({"exp": now() + 600, "tenant_id": "acme"});
        // Another HMAC algorithm than the one configured.
        let hs384 = jsonwebtoken::encode(&Header::new(Algorithm::HS384), &claims, &enc).unwrap();
        assert!(v.tenant_of(&hs384).await.is_err());
        // No `exp` at all.
        let no_exp = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &json!({"tenant_id": "acme"}),
            &enc,
        )
        .unwrap();
        assert!(v.tenant_of(&no_exp).await.is_err());
        // A token that carries an audience while none is configured.
        let aud = jsonwebtoken::encode(
            &Header::new(Algorithm::HS256),
            &json!({"exp": now() + 600, "aud": "billing", "tenant_id": "acme"}),
            &enc,
        )
        .unwrap();
        assert!(v.tenant_of(&aud).await.is_err());
        // `alg: none`.
        let payload = hs384.split('.').nth(1).unwrap();
        let none = format!("eyJhbGciOiJub25lIiwidHlwIjoiSldUIn0.{payload}.");
        assert!(v.tenant_of(&none).await.is_err());
    }
}

/// F7. `CachedStore` caches `find_by_domain` hits per domain, but only forgets them by tenant id
/// on `Deleted`/`Updated`. Domains are managed outside `Tenancy` (`add_domain`/`remove_domain`
/// on the store), so a domain that is removed or moved keeps resolving to its previous owner
/// until the TTL, in the same process.
#[tokio::test]
async fn f7_a_removed_or_moved_domain_stops_resolving_to_its_previous_owner() {
    use tenantry::CachedStore;

    let inner = store(&["acme", "globex"]);
    inner.add_domain("shop.test", id("acme"));
    let cached = CachedStore::new(inner.clone(), Duration::from_secs(300));
    let tenancy = Tenancy::builder(cached.clone())
        .listener(cached.clone())
        .build();
    assert_eq!(
        cached
            .find_by_domain("shop.test")
            .await
            .unwrap()
            .unwrap()
            .id,
        id("acme")
    );

    // The domain moves to `globex` (acme's plan lapsed, globex bought the domain).
    inner.add_domain("shop.test", id("globex"));
    cached.invalidate_domain("shop.test");
    let _ = &tenancy;

    assert_eq!(
        cached
            .find_by_domain("shop.test")
            .await
            .unwrap()
            .unwrap()
            .id,
        id("globex"),
        "the domain still resolves to its previous owner"
    );
}
