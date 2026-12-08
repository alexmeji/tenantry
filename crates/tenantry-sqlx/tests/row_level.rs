//! Single-database tenancy with Row-Level Security against PostgreSQL.

#![allow(clippy::unwrap_used)]

mod common;

use common::{Hotel, hotel};
use sqlx::postgres::PgConnectOptions;
use tenantry::{InMemoryStore, Tenancy};
use tenantry_sqlx::{Error, RowLevel, SqlxBootstrapper, TenantDb, rls};

/// A scratch database with a `rooms` table under RLS, owned by the superuser, and an application
/// role that can use it.
async fn setup() -> Option<(sqlx::PgPool, String, PgConnectOptions, PgConnectOptions)> {
    let options = common::admin_options()?;
    let admin = common::admin_pool(&options).await;
    let prefix = common::unique_prefix();
    let database = format!("{prefix}rls");
    let role = format!("{prefix}app");
    let owner = common::scratch_database(&admin, &options, &database).await;

    sqlx::query(sqlx::AssertSqlSafe(format!(
        "CREATE ROLE \"{role}\" LOGIN PASSWORD 'app' NOSUPERUSER NOBYPASSRLS"
    )))
    .execute(&admin)
    .await
    .unwrap();

    let setup = format!(
        "CREATE TABLE rooms (id bigserial PRIMARY KEY, tenant_id text NOT NULL, name text NOT NULL);
         CREATE TABLE settings (key text PRIMARY KEY, tenant_id text NOT NULL);
         CREATE TABLE invoices (id bigserial PRIMARY KEY, tenant_id bigint NOT NULL, total int NOT NULL);
         {policy}
         {numeric_policy}
         GRANT SELECT, INSERT, UPDATE, DELETE ON rooms, settings, invoices TO \"{role}\";
         GRANT USAGE ON SEQUENCE invoices_id_seq TO \"{role}\";
         GRANT USAGE ON SEQUENCE rooms_id_seq TO \"{role}\";",
        policy = rls::policy_sql("rooms", "tenant_id", "text").unwrap(),
        numeric_policy = rls::policy_sql("invoices", "tenant_id", "bigint").unwrap(),
    );
    let mut conn = sqlx::PgConnection::connect_with(&owner).await.unwrap();
    sqlx::raw_sql(sqlx::AssertSqlSafe(setup))
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::Connection::close(conn).await.unwrap();

    let app = owner.clone().username(&role).password("app");
    Some((admin, database, owner, app))
}

async fn teardown(admin: &sqlx::PgPool, database: &str) {
    common::drop_databases(admin, database).await;
    let role = database.trim_end_matches("rls").to_owned() + "app";
    sqlx::query(sqlx::AssertSqlSafe(format!(
        "DROP ROLE IF EXISTS \"{role}\""
    )))
    .execute(admin)
    .await
    .unwrap();
}

use sqlx::Connection as _;

#[tokio::test(flavor = "multi_thread")]
async fn rows_are_isolated_by_the_database_itself() {
    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    // One connection, so every tenant reuses the same one: nothing may carry over.
    let row_level = RowLevel::builder(app)
        .max_connections(1)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(row_level.clone()))
        .build();

    for id in ["alpha", "beta"] {
        tenancy
            .run(hotel(id), async move {
                let db = TenantDb::current().unwrap();
                let mut conn = db.acquire().await.unwrap();
                // No tenant_id: the column default fills it in.
                sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
                    .bind(format!("{id}-101"))
                    .execute(&mut *conn)
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
    }

    for id in ["alpha", "beta"] {
        let (rooms, foreign_insert) = tenancy
            .run(hotel(id), async {
                let db = TenantDb::current().unwrap();
                let mut tx = db.begin().await.unwrap();
                let rooms: Vec<String> = sqlx::query_scalar("SELECT name FROM rooms")
                    .fetch_all(&mut *tx)
                    .await
                    .unwrap();
                // Writing a row for another tenant is rejected by the policy's WITH CHECK.
                let foreign_insert =
                    sqlx::query("INSERT INTO rooms (tenant_id, name) VALUES ('other', 'x')")
                        .execute(&mut *tx)
                        .await;
                (rooms, foreign_insert)
            })
            .await
            .unwrap();
        assert_eq!(rooms, vec![format!("{id}-101")]);
        let err = foreign_insert.unwrap_err();
        assert!(err.to_string().contains("row-level security"), "{err}");
    }

    // Without a tenant: no rows, and inserts fail.
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(row_level.pool())
        .await
        .unwrap();
    assert_eq!(count, 0);
    assert!(
        sqlx::query("INSERT INTO rooms (name) VALUES ('orphan')")
            .execute(row_level.pool())
            .await
            .is_err()
    );

    drop(tenancy);
    row_level.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn roles_that_bypass_rls_are_refused() {
    let Some((admin, database, owner, _app)) = setup().await else {
        return;
    };
    // The test URL's user is a superuser.
    let err = RowLevel::builder(owner.clone()).build().await.unwrap_err();
    assert!(matches!(err, Error::RlsBypass), "{err:?}");

    let tooling = RowLevel::builder(owner)
        .allow_rls_bypass()
        .build()
        .await
        .unwrap();
    tooling.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn audit_finds_tenant_tables_without_a_policy() {
    let Some((admin, database, owner, _app)) = setup().await else {
        return;
    };
    let pool = common::admin_pool(&owner).await;
    // `settings` has a tenant column but no policy.
    assert_eq!(
        rls::audit(&pool, "tenant_id", &[]).await.unwrap(),
        ["public.settings"]
    );
    assert!(
        rls::audit(&pool, "tenant_id", &["public.settings"])
            .await
            .unwrap()
            .is_empty()
    );

    pool.close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn behind_a_transaction_pooler_only_transactions_are_allowed() {
    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    let row_level = RowLevel::builder(app)
        .transaction_pooler()
        .build()
        .await
        .unwrap();
    let db = tenantry_sqlx::Isolation::from(row_level.clone())
        .tenant_db(&hotel("alpha"))
        .unwrap();

    assert!(matches!(
        db.acquire().await,
        Err(Error::TransactionRequired)
    ));

    let mut tx = db.begin().await.unwrap();
    sqlx::query("INSERT INTO rooms (name) VALUES ('101')")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // The setting was local to the transaction: nothing is left on the connection.
    let leftover: String = sqlx::query_scalar("SELECT current_setting('tenantry.tenant_id', true)")
        .fetch_one(row_level.pool())
        .await
        .unwrap();
    assert_eq!(leftover, "");

    row_level.pool().close().await;
    teardown(&admin, &database).await;
}

/// Any code using the bare pool, here plain sqlx, standing in for an ORM, is isolated by the
/// tenant scope it runs in. Two connections shared by 8 tenants × 16 concurrent tasks force
/// tenants to take turns on the same physical connections.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bare_pool_follows_the_tenant_scope() {
    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    let row_level = RowLevel::builder(app)
        .max_connections(2)
        .build()
        .await
        .unwrap();
    let pool = row_level.pool().clone();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(row_level.clone()))
        .build();

    let ids: Vec<String> = (0..8).map(|i| format!("h{i}")).collect();
    for id in &ids {
        let pool = pool.clone();
        let name = format!("{id}-room");
        tenancy
            .run(hotel(id), async move {
                sqlx::query("INSERT INTO rooms (name) VALUES ($1)")
                    .bind(name)
                    .execute(&pool)
                    .await
                    .unwrap();
            })
            .await
            .unwrap();
    }

    let mut tasks = Vec::new();
    for id in &ids {
        for _ in 0..16 {
            let (tenancy, pool, id) = (tenancy.clone(), pool.clone(), id.clone());
            tasks.push(tokio::spawn(async move {
                tenancy
                    .run(hotel(&id), async {
                        for _ in 0..5 {
                            let rooms: Vec<String> = sqlx::query_scalar("SELECT name FROM rooms")
                                .fetch_all(&pool)
                                .await
                                .unwrap();
                            assert_eq!(rooms, vec![format!("{id}-room")]);
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
            }));
        }
    }
    for task in tasks {
        task.await.unwrap();
    }

    tenancy
        .run(hotel("h0"), async {
            // `tenantry::spawn` carries the tenant into the new task...
            let carried = tenantry::spawn({
                let pool = pool.clone();
                async move {
                    sqlx::query_scalar::<_, i64>("SELECT count(*) FROM rooms")
                        .fetch_one(&pool)
                        .await
                        .unwrap()
                }
            });
            assert_eq!(carried.await.unwrap(), 1);
            // ...a plain `tokio::spawn` doesn't, and the pool fails closed: no rows.
            let plain = tokio::spawn({
                let pool = pool.clone();
                async move {
                    sqlx::query_scalar::<_, i64>("SELECT count(*) FROM rooms")
                        .fetch_one(&pool)
                        .await
                        .unwrap()
                }
            });
            assert_eq!(plain.await.unwrap(), 0);
            // `TenantDb::pool` works inside the scope.
            let db = TenantDb::current().unwrap();
            assert!(db.pool().await.is_ok());
        })
        .await
        .unwrap();

    // Outside any scope: no rows, and `TenantDb::pool` refuses.
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(count, 0);
    let manual = tenantry_sqlx::Isolation::from(row_level.clone())
        .tenant_db(&hotel("h0"))
        .unwrap();
    assert!(matches!(
        manual.pool().await,
        Err(Error::Tenancy(tenantry::TenancyError::NoTenant))
    ));
    // Manual mode still works through `acquire`, which sets the tenant explicitly.
    let mut conn = manual.acquire().await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert_eq!(count, 1);
    drop(conn);

    drop(tenancy);
    row_level.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn behind_a_transaction_pooler_the_bare_pool_never_carries_a_tenant() {
    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    let row_level = RowLevel::builder(app)
        .transaction_pooler()
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(row_level.clone()))
        .build();
    let pool = row_level.pool().clone();

    tenancy
        .run(hotel("alpha"), async {
            let db = TenantDb::current().unwrap();
            assert!(matches!(db.pool().await, Err(Error::TransactionRequired)));
            let mut tx = db.begin().await.unwrap();
            sqlx::query("INSERT INTO rooms (name) VALUES ('101')")
                .execute(&mut *tx)
                .await
                .unwrap();
            tx.commit().await.unwrap();
            // Inside the scope, the bare pool still sees nothing: no session-level setting.
            let count: i64 = sqlx::query_scalar("SELECT count(*) FROM rooms")
                .fetch_one(&pool)
                .await
                .unwrap();
            assert_eq!(count, 0);
        })
        .await
        .unwrap();

    drop(tenancy);
    row_level.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fleet_migrations_are_refused_in_row_level_mode() {
    use tenantry_sqlx::MigrateFleet as _;

    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    let row_level = RowLevel::builder(app).build().await.unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::with_tenants([hotel("a")])).build();
    let err = tenancy
        .for_each_tenant()
        .migrate(row_level.clone(), common::migrator().await)
        .await
        .unwrap_err();
    assert!(matches!(err, Error::Unsupported(_)), "{err:?}");

    row_level.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn numeric_tenant_columns_only_match_the_canonical_id() {
    let Some((admin, database, _owner, app)) = setup().await else {
        return;
    };
    let row_level = RowLevel::builder(app)
        .max_connections(2)
        .build()
        .await
        .unwrap();
    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(SqlxBootstrapper::<Hotel>::new(row_level.clone()))
        .build();
    let invoices = || async {
        let pool = TenantDb::current().unwrap().pool().await.unwrap();
        sqlx::query_scalar::<_, i32>("SELECT total FROM invoices")
            .fetch_all(&pool)
            .await
            .unwrap()
    };

    tenancy
        .run(hotel("7"), async {
            let pool = TenantDb::current().unwrap().pool().await.unwrap();
            sqlx::query("INSERT INTO invoices (total) VALUES (100)")
                .execute(&pool)
                .await
                .unwrap();
        })
        .await
        .unwrap();
    assert_eq!(tenancy.run(hotel("7"), invoices()).await.unwrap(), [100]);
    // Other spellings of 7 are other tenants: they see nothing and can't write as 7.
    for alias in ["07", "007"] {
        assert!(
            tenancy
                .run(hotel(alias), invoices())
                .await
                .unwrap()
                .is_empty(),
            "{alias}"
        );
        let insert = tenancy
            .run(hotel(alias), async {
                let pool = TenantDb::current().unwrap().pool().await.unwrap();
                sqlx::query("INSERT INTO invoices (total) VALUES (1)")
                    .execute(&pool)
                    .await
            })
            .await
            .unwrap();
        assert!(insert.is_err(), "{alias}");
    }

    drop(tenancy);
    row_level.pool().close().await;
    teardown(&admin, &database).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn audit_finds_views_and_extra_policies_that_expose_every_tenant() {
    let Some((admin, database, owner, _app)) = setup().await else {
        return;
    };
    let pool = common::admin_pool(&owner).await;
    // Owned by the superuser, like the tables.
    sqlx::raw_sql(
        "CREATE VIEW room_names AS SELECT tenant_id, name FROM rooms;
         CREATE VIEW room_names_safe WITH (security_invoker = true) AS SELECT tenant_id, name FROM rooms;
         CREATE MATERIALIZED VIEW room_counts AS SELECT tenant_id, count(*) FROM rooms GROUP BY 1;
         CREATE POLICY everyone ON invoices USING (true);",
    )
    .execute(&pool)
    .await
    .unwrap();
    assert_eq!(
        rls::audit(&pool, "tenant_id", &["public.settings"])
            .await
            .unwrap(),
        ["public.invoices", "public.room_counts", "public.room_names"]
    );

    pool.close().await;
    teardown(&admin, &database).await;
}
