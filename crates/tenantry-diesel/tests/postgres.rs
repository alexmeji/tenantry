//! Against PostgreSQL. Skipped without `TENANTRY_TEST_DATABASE_URL`, unless `TENANTRY_REQUIRE_DB`
//! is set.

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

#[tokio::test]
async fn schema_per_tenant() {
    let Some(admin) = admin_url() else { return };
    let scratch = Scratch::new(admin).await;
    // One connection: every transaction reuses the one before it.
    let pool = TenantPool::schema(&scratch.url(true), "tenant_")
        .unwrap()
        .max_size(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();

    for tenant in ["acme", "globex", "acme"] {
        let pool = pool.clone();
        let names = tenancy
            .run(hotel(tenant), async move {
                pool.transaction(async |conn| {
                    Ok::<_, Error>(
                        rooms::table
                            .select(rooms::name)
                            .load::<String>(conn)
                            .await?,
                    )
                })
                .await
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(names, [format!("{tenant} suite")]);
    }

    // A failed transaction rolls back, and the tenant setting goes with it.
    let result = tenancy
        .run(hotel("acme"), {
            let pool = pool.clone();
            async move {
                pool.transaction(async |conn| {
                    diesel::insert_into(rooms::table)
                        .values(rooms::name.eq("ghost"))
                        .execute(conn)
                        .await?;
                    Err::<(), _>(Error::Query(diesel::result::Error::RollbackTransaction))
                })
                .await
            }
        })
        .await
        .unwrap();
    assert!(result.is_err());
    let count = tenancy
        .run(hotel("acme"), {
            let pool = pool.clone();
            async move {
                pool.transaction(async |conn| {
                    Ok::<_, Error>(rooms::table.count().get_result::<i64>(conn).await?)
                })
                .await
            }
        })
        .await
        .unwrap()
        .unwrap();
    assert_eq!(count, 1);

    // Outside a tenant scope there is no transaction to run.
    let outside = pool.transaction(async |_conn| Ok::<_, Error>(())).await;
    assert!(matches!(outside, Err(Error::Tenancy(_))));

    drop(pool);
    scratch.drop().await;
}

#[tokio::test]
async fn row_level_security() {
    let Some(admin) = admin_url() else { return };
    let scratch = Scratch::new(admin).await;

    // The admin role is a superuser: RLS would filter nothing.
    let refused = TenantPool::row_level(&scratch.url(false)).build().await;
    assert!(matches!(refused, Err(Error::RoleBypassesRls)));

    let pool = TenantPool::row_level(&scratch.url(true))
        .max_size(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();
    for (tenant, guest) in [("acme", "Ada"), ("globex", "Grace"), ("acme", "Ada")] {
        let pool = pool.clone();
        let guests = tenancy
            .run(hotel(tenant), async move {
                pool.transaction(async |conn| {
                    Ok::<_, Error>(
                        bookings::table
                            .select(bookings::guest)
                            .load::<String>(conn)
                            .await?,
                    )
                })
                .await
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(guests, [guest]);
    }

    // The policy also refuses writes for another tenant.
    let pool2 = pool.clone();
    let foreign = tenancy
        .run(hotel("acme"), async move {
            pool2
                .transaction(async |conn| {
                    diesel::insert_into(bookings::table)
                        .values((bookings::tenant_id.eq("globex"), bookings::guest.eq("Eve")))
                        .execute(conn)
                        .await?;
                    Ok::<_, Error>(())
                })
                .await
        })
        .await
        .unwrap();
    assert!(foreign.is_err());

    drop(pool);
    scratch.drop().await;
}

/// With every connection in use, a transaction gives up after the acquire timeout instead of
/// waiting forever.
#[tokio::test]
async fn a_full_pool_fails_with_exhausted_after_the_acquire_timeout() {
    use std::time::Duration;

    let Some(admin) = admin_url() else { return };
    let scratch = Scratch::new(admin).await;
    let pool = TenantPool::schema(&scratch.url(true), "tenant_")
        .unwrap()
        .max_size(1)
        .acquire_timeout(Duration::from_millis(100))
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new()).build();

    let (release, hold) = tokio::sync::oneshot::channel::<()>();
    let (taken, held) = tokio::sync::oneshot::channel::<()>();
    let busy = tokio::spawn({
        let (pool, tenancy) = (pool.clone(), tenancy.clone());
        async move {
            tenancy
                .run(hotel("acme"), async move {
                    pool.transaction(async |_conn| {
                        taken.send(()).unwrap();
                        hold.await.unwrap();
                        Ok::<_, Error>(())
                    })
                    .await
                })
                .await
        }
    });
    held.await.unwrap();

    let blocked = tokio::time::timeout(
        Duration::from_secs(10),
        tenancy.run(hotel("globex"), {
            let pool = pool.clone();
            async move { pool.transaction(async |_conn| Ok::<_, Error>(())).await }
        }),
    )
    .await
    .expect("the transaction waited past the acquire timeout")
    .unwrap();
    assert!(matches!(blocked, Err(Error::Exhausted)), "{blocked:?}");

    release.send(()).unwrap();
    busy.await.unwrap().unwrap().unwrap();
    drop(pool);
    scratch.drop().await;
}

/// The transaction future can move between threads (an Axum handler needs that).
#[allow(dead_code)]
fn transaction_is_send(pool: TenantPool) {
    fn send<T: Send>(_: T) {}
    send(async move {
        pool.transaction(async |conn| {
            Ok::<_, Error>(rooms::table.count().get_result::<i64>(conn).await?)
        })
        .await
    });
}
