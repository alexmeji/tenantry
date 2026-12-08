//! Regression tests from the second security review (journal 10). Each test asserts the secure
//! behaviour; it failed before its fix.

#![allow(missing_docs, clippy::unwrap_used, clippy::expect_used)]

use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use diesel::prelude::*;
use diesel_async::{AsyncConnection, AsyncPgConnection, RunQueryDsl, SimpleAsyncConnection};
use tenantry::{InMemoryStore, Tenancy, Tenant, TenantId};
use tenantry_diesel::{Error, TenantPool};

diesel::table! {
    rooms (id) {
        id -> Int4,
        name -> Text,
    }
}

diesel::table! {
    bookings (id) {
        id -> Int4,
        tenant_id -> Text,
        guest -> Text,
    }
}

#[derive(Clone)]
struct Hotel {
    id: TenantId,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

fn hotel(id: &str) -> Hotel {
    Hotel {
        id: id.parse().unwrap(),
    }
}

fn admin_url() -> Option<String> {
    match std::env::var("TENANTRY_TEST_DATABASE_URL") {
        Ok(url) => Some(url),
        Err(_) => {
            assert!(
                std::env::var_os("TENANTRY_REQUIRE_DB").is_none(),
                "TENANTRY_REQUIRE_DB is set but TENANTRY_TEST_DATABASE_URL is not"
            );
            eprintln!("skipping: TENANTRY_TEST_DATABASE_URL is not set");
            None
        }
    }
}

/// `url` with another database, and optionally another user and password.
fn with(url: &str, database: &str, user: Option<&str>) -> String {
    let (scheme_auth, rest) = url.split_once('@').unwrap();
    let scheme_auth = match user {
        Some(user) => format!("postgres://{user}:{user}"),
        None => scheme_auth.to_owned(),
    };
    let host = rest.rsplit_once('/').map_or(rest, |(host, _)| host);
    format!("{scheme_auth}@{host}/{database}")
}

async fn exec(conn: &mut AsyncPgConnection, sql: &str) {
    conn.batch_execute(sql).await.unwrap();
}

/// A scratch database with two tenant schemas and an RLS table, and an ordinary role.
struct Scratch {
    admin: String,
    database: String,
    role: String,
}

impl Scratch {
    async fn new(admin: String) -> Self {
        // The clock alone can repeat between parallel tests (microsecond resolution on macOS).
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_micros();
        let database = format!(
            "tenantry_diesel_{}_{n}_{}",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        );
        let role = format!("{database}_app");
        let mut conn = AsyncPgConnection::establish(&admin).await.unwrap();
        exec(&mut conn, &format!("CREATE DATABASE {database}")).await;
        exec(
            &mut conn,
            &format!("CREATE ROLE {role} LOGIN PASSWORD '{role}'"),
        )
        .await;

        let mut db = AsyncPgConnection::establish(&with(&admin, &database, None))
            .await
            .unwrap();
        for tenant in ["acme", "globex"] {
            exec(
                &mut db,
                &format!(
                    "CREATE SCHEMA tenant_{tenant};
                     CREATE TABLE tenant_{tenant}.rooms (id serial PRIMARY KEY, name text NOT NULL);
                     INSERT INTO tenant_{tenant}.rooms (name) VALUES ('{tenant} suite');
                     GRANT USAGE ON SCHEMA tenant_{tenant} TO {role};
                     GRANT ALL ON ALL TABLES IN SCHEMA tenant_{tenant} TO {role};
                     GRANT ALL ON ALL SEQUENCES IN SCHEMA tenant_{tenant} TO {role};"
                ),
            )
            .await;
        }
        exec(
            &mut db,
            "CREATE TABLE bookings (id serial PRIMARY KEY, tenant_id text NOT NULL, guest text NOT NULL)",
        )
        .await;
        exec(
            &mut db,
            &tenantry_postgres::rls::policy_sql("bookings", "tenant_id", "text").unwrap(),
        )
        .await;
        exec(
            &mut db,
            &format!(
                "INSERT INTO bookings (tenant_id, guest) VALUES ('acme', 'Ada'), ('globex', 'Grace');
                 GRANT ALL ON bookings TO {role}; GRANT ALL ON SEQUENCE bookings_id_seq TO {role};"
            ),
        )
        .await;
        Self {
            admin,
            database,
            role,
        }
    }

    fn url(&self, as_app: bool) -> String {
        with(
            &self.admin,
            &self.database,
            as_app.then_some(self.role.as_str()),
        )
    }

    async fn drop(self) {
        let mut conn = AsyncPgConnection::establish(&self.admin).await.unwrap();
        exec(
            &mut conn,
            &format!("DROP DATABASE {} WITH (FORCE)", self.database),
        )
        .await;
        exec(&mut conn, &format!("DROP ROLE {}", self.role)).await;
    }
}

#[derive(diesel::QueryableByName)]
struct Guest {
    #[diesel(sql_type = diesel::sql_types::Text)]
    guest: String,
}

/// Finding: "there is no session-level state to clean up" doesn't hold. A temporary table one
/// tenant creates in its transaction outlives the transaction, on a connection the next tenant
/// gets; `pg_temp` is searched first and has no Row-Level Security. (Journal 07 fixed the same
/// leak in tenantry-sqlx with `DISCARD TEMP` on release.)
#[tokio::test]
async fn a_temporary_table_does_not_reach_the_next_tenant() {
    let Some(admin) = admin_url() else { return };
    let scratch = Scratch::new(admin).await;
    let pool = TenantPool::row_level(&scratch.url(true))
        .max_size(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();

    // acme builds a report in a temporary table (as a monthly export would).
    let p = pool.clone();
    tenancy
        .run(hotel("acme"), async move {
            p.transaction(async |conn| {
                conn.batch_execute(
                    "CREATE TEMP TABLE IF NOT EXISTS report AS SELECT guest FROM bookings",
                )
                .await?;
                Ok::<_, Error>(())
            })
            .await
        })
        .await
        .unwrap()
        .unwrap();

    // globex runs the same code path on the same pooled connection.
    let p = pool.clone();
    let seen = tenancy
        .run(hotel("globex"), async move {
            p.transaction(async |conn| {
                conn.batch_execute(
                    "CREATE TEMP TABLE IF NOT EXISTS report AS SELECT guest FROM bookings",
                )
                .await?;
                Ok::<_, Error>(
                    diesel::sql_query("SELECT guest FROM report")
                        .load::<Guest>(conn)
                        .await?,
                )
            })
            .await
        })
        .await
        .unwrap()
        .unwrap();
    let seen: Vec<String> = seen.into_iter().map(|g| g.guest).collect();

    drop(pool);
    scratch.drop().await;
    assert_eq!(seen, ["Grace"], "globex read acme's temporary table");
}

/// A session-level `SET` inside the transaction survives its commit: the transaction-local
/// tenant setting is undone, but the session default it falls back to is now another tenant's.
#[tokio::test]
async fn a_session_level_set_does_not_outlive_the_transaction() {
    let Some(admin) = admin_url() else { return };
    let scratch = Scratch::new(admin).await;
    let pool = TenantPool::schema(&scratch.url(true), "tenant_")
        .unwrap()
        .max_size(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();

    let p = pool.clone();
    let _ = tenancy
        .run(hotel("acme"), async move {
            p.transaction(async |conn| {
                conn.batch_execute("SET search_path TO tenant_acme").await?;
                Ok::<_, Error>(())
            })
            .await
        })
        .await
        .unwrap();

    // globex's code ends its transaction early (a script with its own COMMIT): the
    // transaction-local setting is gone and the session default applies.
    let p = pool.clone();
    let seen = tenancy
        .run(hotel("globex"), async move {
            p.transaction(async |conn| {
                conn.batch_execute("COMMIT").await?;
                Ok::<_, Error>(rooms::table.select(rooms::name).load::<String>(conn).await)
            })
            .await
        })
        .await
        .unwrap();
    drop(pool);
    scratch.drop().await;
    if let Ok(Ok(names)) = seen {
        panic!("after its transaction ended, globex's connection read {names:?}");
    }
}

/// A cancelled transaction must not leave its connection, still inside the transaction, for the
/// next tenant.
#[tokio::test]
async fn a_cancelled_transaction_does_not_swallow_the_next_tenants_writes() {
    let Some(admin) = admin_url() else { return };
    let scratch = Scratch::new(admin).await;
    let pool = TenantPool::schema(&scratch.url(true), "tenant_")
        .unwrap()
        .max_size(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();

    let p = pool.clone();
    let t = tenancy.clone();
    let cancelled = tokio::time::timeout(std::time::Duration::from_millis(300), async move {
        t.run(hotel("acme"), async move {
            p.transaction(async |conn| {
                conn.batch_execute("SELECT pg_sleep(2)").await?;
                Ok::<_, Error>(())
            })
            .await
        })
        .await
    })
    .await;
    assert!(cancelled.is_err());

    let p = pool.clone();
    tenancy
        .run(hotel("globex"), async move {
            p.transaction(async |conn| {
                diesel::insert_into(rooms::table)
                    .values(rooms::name.eq("written"))
                    .execute(conn)
                    .await?;
                Ok::<_, Error>(())
            })
            .await
        })
        .await
        .unwrap()
        .unwrap();
    drop(pool);

    let mut db = AsyncPgConnection::establish(&scratch.url(false))
        .await
        .unwrap();
    let names: Vec<String> =
        diesel::sql_query("SELECT name AS guest FROM tenant_globex.rooms ORDER BY id")
            .load::<Guest>(&mut db)
            .await
            .unwrap()
            .into_iter()
            .map(|g| g.guest)
            .collect();
    drop(db);
    scratch.drop().await;
    assert_eq!(names, ["globex suite", "written"]);
}
