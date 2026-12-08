//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used, missing_docs)]

use std::path::{Path, PathBuf};

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db;
use laravel::db::sqlx::sqlite::SqliteConnectOptions;
use laravel::db::sqlx::{ConnectOptions, Connection};
use laravel::http::Request;
use laravel::testing::MakesHttpRequests;
use tenantry::resolve::http::SubdomainResolver;
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_laravel::{Group, TenancyServiceProvider, TenantConnections};
use tenantry_tower::TenancyLayer;

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

/// `central.sqlite` plus a file per tenant. Each has a `users` table whose user #1 is that
/// tenant's own administrator.
async fn databases(test: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("tenantry-secrev-{test}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    for owner in ["central", "acme", "globex"] {
        let file = if owner == "central" {
            dir.join("central.sqlite")
        } else {
            dir.join(format!("hotel_{owner}.sqlite"))
        };
        let mut conn = SqliteConnectOptions::new()
            .filename(file)
            .create_if_missing(true)
            .connect()
            .await
            .unwrap();
        laravel::db::sqlx::query("CREATE TABLE users (id INTEGER PRIMARY KEY, name TEXT NOT NULL)")
            .execute(&mut conn)
            .await
            .unwrap();
        laravel::db::sqlx::query("INSERT INTO users (id, name) VALUES (1, ?)")
            .bind(format!("administrator of {owner}"))
            .execute(&mut conn)
            .await
            .unwrap();
        conn.close().await.unwrap();
    }
    dir
}

/// What a hand-written login does after checking a password against the tenant's `users` table:
/// remember the user's id in the session.
async fn login(request: Request) -> laravel::Result<String> {
    request.session()?.put("user_id", 1_i64);
    Ok(String::from("logged in"))
}

/// What every later request does: load the session's user from the default connection.
async fn me(request: Request) -> laravel::Result<String> {
    // The only user id this test ever stores is 1.
    if request.session()?.get::<i64>("user_id") != Some(1) {
        return Ok(String::from("guest"));
    }
    let name = db::query!("SELECT name FROM users WHERE id = 1")
        .scalar::<String>()
        .await?
        .unwrap_or_default();
    Ok(format!("signed in as {name}"))
}

fn application(dir: &Path) -> Application {
    let store = InMemoryStore::with_tenants(["acme", "globex"].map(|s| Hotel {
        id: s.parse().unwrap(),
    }));
    let layer = TenancyLayer::new(
        Tenancy::builder(store.clone()).build(),
        SubdomainResolver::new(store, ["example.test"]),
    );
    let central =
        ConnectionConfig::sqlite(SqliteConnectOptions::new().filename(dir.join("central.sqlite")));
    let connections = TenantConnections::sqlite_files(dir, "hotel_")
        .unwrap()
        .build()
        .unwrap();

    Application::configure()
        .replace_env(Env::default())
        .with_config(move |config, _| {
            // APP_URL is the central domain; TrustHosts then trusts its subdomains.
            config.app.url = "http://example.test".into();
            // A throwaway test key (32 bytes of `a`): one APP_KEY for the whole application.
            config.app.key = Some("base64:YWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWFhYWE=".into());
            config.database.default = "central".into();
            config
                .database
                .connections
                .insert("central".into(), central);
        })
        .with_routing(|routing, _| {
            routing.web(|route| {
                route.get("/login", login);
                route.get("/me", me);
            });
        })
        .with_providers(|providers| {
            providers.add(TenancyServiceProvider::new(layer, connections).group(Group::Web));
        })
        .create()
}

/// L1. The provider puts tenancy AFTER `StartSession`, so one session store (and one encryption
/// key) serves every tenant and nothing binds a session to the tenant it was started under. A
/// session cookie issued on `acme.example.test` is honoured on `globex.example.test`: whatever
/// the application keeps in the session (a user id, a role, "2FA passed", an impersonation flag)
/// now refers to the OTHER tenant's database.
///
/// The attacker owns tenant `acme` (anyone can sign up for a tenant), logs in there as its user
/// #1, and replays the cookie against the victim tenant's host.
#[tokio::test]
async fn l1_a_session_started_under_one_tenant_is_not_honoured_under_another() {
    let dir = databases("session").await;
    let app = application(&dir);

    let login = app.get("/login").header("host", "acme.example.test").await;
    login.assert_ok();
    app.get("/me")
        .header("host", "acme.example.test")
        .with_cookies_from(&login)
        .await
        .assert_see("signed in as administrator of acme");

    let replay = app
        .get("/me")
        .header("host", "globex.example.test")
        .with_cookies_from(&login)
        .await;
    assert_eq!(
        replay.text(),
        "guest",
        "tenant acme's session cookie was accepted on globex's host"
    );
}
