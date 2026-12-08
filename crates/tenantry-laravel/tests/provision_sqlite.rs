//! Provisioning and migrating tenants with a SQLite database file each.

#![cfg(feature = "sqlite")]
#![allow(clippy::unwrap_used)]
// The `migrations!` files have a `pub` `migrate`, as Laravel requires.
#![allow(unreachable_pub)]

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use laravel::Application;
use laravel::config::Env;
use laravel::config::database::ConnectionConfig;
use laravel::db::{self, Migrations};
use laravel::testing::MakesConsoleRequests;
use tenantry::resolve::http::HeaderResolver;
use tenantry::{
    BoxError, InMemoryStore, Listener, Tenancy, TenancyEvent, Tenant, TenantId, TenantStore as _,
};
use tenantry_laravel::{Group, TenancyServiceProvider, TenantConnections, TenantProvisioner};
use tenantry_tower::TenancyLayer;

laravel::db::migrations!(fn tenant_migrations = "tests/tenant_migrations");
laravel::db::migrations!(fn tenant_migrations_v2 = "tests/tenant_migrations_v2");
laravel::db::migrations!(fn broken_migrations = "tests/tenant_migrations_broken");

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

/// A tenant id and the versions of a `Migrated` event.
type MigratedEvent = (String, Vec<i64>);

/// Records the `Migrated` events.
#[derive(Clone, Default)]
struct Migrated(Arc<Mutex<Vec<MigratedEvent>>>);

impl Listener for Migrated {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        if let TenancyEvent::Migrated { id, versions } = event {
            self.0
                .lock()
                .unwrap()
                .push((id.to_string(), versions.to_vec()));
        }
        Ok(())
    }
}

struct Setup {
    dir: PathBuf,
    app: Application,
    tenancy: Tenancy<InMemoryStore<Hotel>>,
    connections: TenantConnections,
    migrated: Migrated,
}

fn setup(test: &str, migrations: Migrations, fleet: Migrations, drop_on_delete: bool) -> Setup {
    let dir = std::env::temp_dir().join(format!(
        "tenantry-laravel-provision-{test}-{}",
        std::process::id()
    ));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();

    let connections = TenantConnections::sqlite_files(&dir, "hotel_")
        .unwrap()
        .build()
        .unwrap();
    let store = InMemoryStore::<Hotel>::new();
    let migrated = Migrated::default();
    let tenancy = Tenancy::builder(store.clone())
        .spawner(tenantry_laravel::spawn)
        .listener_with({
            let connections = connections.clone();
            move |events| {
                let provisioner =
                    TenantProvisioner::new(connections, events).migrations(migrations);
                if drop_on_delete {
                    provisioner.drop_storage_on_delete()
                } else {
                    provisioner
                }
            }
        })
        .listener(migrated.clone())
        .build();
    let layer = TenancyLayer::builder(tenancy.clone(), HeaderResolver::new(store, "x-tenant"))
        .allow_untrusted_resolution()
        .build()
        .unwrap();

    let provider = TenancyServiceProvider::new(layer, connections.clone())
        .group(Group::Api)
        .migrations(tenancy.clone(), fleet);
    let app = Application::configure()
        .replace_env(Env::default())
        .with_config(|config, _| {
            config.database.default = "central".into();
            config
                .database
                .connections
                .insert("central".into(), ConnectionConfig::new("sqlite::memory:"));
        })
        .with_providers(|providers| {
            providers.add(provider);
        })
        .create();

    Setup {
        dir,
        app,
        tenancy,
        connections,
        migrated,
    }
}

fn file(dir: &Path, id: &str) -> PathBuf {
    dir.join(format!("hotel_{id}.sqlite"))
}

/// The rows of `table` in tenant `id`'s database, through its connection.
async fn names(s: &Setup, id: &str, table: &str) -> Vec<String> {
    let tenancy = s.tenancy.clone();
    let connections = s.connections.clone();
    let sql = format!("SELECT name FROM {table} ORDER BY id");
    s.app
        .scope(async move || {
            tenancy
                .run(hotel(id), async {
                    connections
                        .scope(async {
                            db::default_connection()
                                .unwrap()
                                .query(db::sqlx::AssertSqlSafe(sql))
                                .select_as::<(String,)>()
                                .await
                                .unwrap()
                        })
                        .await
                        .unwrap()
                })
                .await
                .unwrap()
        })
        .await
        .into_iter()
        .map(|(name,)| name)
        .collect()
}

#[tokio::test]
async fn a_new_tenant_gets_a_migrated_database() {
    let s = setup("new", tenant_migrations(), tenant_migrations(), false);
    let tenancy = s.tenancy.clone();
    s.app
        .scope(async move || tenancy.create(hotel("acme")).await)
        .await
        .unwrap();

    assert!(file(&s.dir, "acme").exists());
    // The second migration's query ran on the tenant's connection.
    assert_eq!(names(&s, "acme", "rooms").await, ["first"]);
    assert_eq!(
        *s.migrated.0.lock().unwrap(),
        [(
            "acme".to_owned(),
            vec![20_260_101_000_000, 20_260_102_000_000]
        )]
    );
}

#[tokio::test]
async fn a_failed_migration_leaves_no_tenant_and_no_file() {
    let mut migrations = tenant_migrations();
    migrations.add(broken_migrations());
    let s = setup("failed", migrations, tenant_migrations(), false);
    let tenancy = s.tenancy.clone();
    let result = s
        .app
        .scope(async move || tenancy.create(hotel("acme")).await)
        .await;

    assert!(result.is_err());
    assert!(!file(&s.dir, "acme").exists());
    let tenancy = s.tenancy.clone();
    assert!(
        s.app
            .scope(async move || tenancy
                .store()
                .find(&"acme".parse().unwrap())
                .await
                .unwrap())
            .await
            .is_none()
    );
}

#[tokio::test]
async fn an_existing_file_is_never_adopted_or_removed() {
    let s = setup("existing", tenant_migrations(), tenant_migrations(), false);
    std::fs::write(file(&s.dir, "acme"), b"someone else's data").unwrap();
    let tenancy = s.tenancy.clone();
    let result = s
        .app
        .scope(async move || tenancy.create(hotel("acme")).await)
        .await;

    assert!(result.is_err());
    assert_eq!(
        std::fs::read(file(&s.dir, "acme")).unwrap(),
        b"someone else's data"
    );
}

#[tokio::test]
async fn deleting_a_tenant_drops_its_file_when_asked() {
    for drop_on_delete in [false, true] {
        let s = setup(
            &format!("delete-{drop_on_delete}"),
            tenant_migrations(),
            tenant_migrations(),
            drop_on_delete,
        );
        let tenancy = s.tenancy.clone();
        let connections = s.connections.clone();
        s.app
            .scope(async move || {
                tenancy.create(hotel("acme")).await.unwrap();
                tenancy.delete(&"acme".parse().unwrap()).await.unwrap();
                assert_eq!(connections.registered(), 0);
            })
            .await;
        assert_eq!(file(&s.dir, "acme").exists(), !drop_on_delete);
    }
}

#[tokio::test]
async fn the_migrate_command_brings_every_tenant_up_to_date() {
    let mut fleet = tenant_migrations();
    fleet.add(tenant_migrations_v2());
    let s = setup("command", tenant_migrations(), fleet, false);
    let tenancy = s.tenancy.clone();
    s.app
        .scope(async move || {
            for id in ["acme", "globex"] {
                tenancy.create(hotel(id)).await.unwrap();
            }
        })
        .await;

    // Without APP_ENV the application counts as production, as for Laravel's `migrate`.
    s.app
        .command("tenantry:migrate")
        .await
        .assert_failed()
        .assert_error_output_contains("--force");
    assert!(names(&s, "acme", "rooms").await.len() == 1);

    s.app
        .command("tenantry:migrate --force")
        .await
        .assert_successful()
        .assert_output_contains("acme: 2026_02_01_000000_create_guests_table migrated")
        .assert_output_contains("globex: 2026_02_01_000000_create_guests_table migrated");
    assert!(names(&s, "globex", "guests").await.is_empty());

    // Nothing left to run; one tenant only.
    s.app
        .command("tenantry:migrate acme --force")
        .await
        .assert_successful()
        .assert_output_contains("acme: nothing to migrate")
        .assert_output_missing("globex");
}

#[tokio::test]
async fn the_migrate_command_reports_failures() {
    let mut fleet = tenant_migrations();
    fleet.add(broken_migrations());
    let s = setup("command-fails", tenant_migrations(), fleet, false);
    let tenancy = s.tenancy.clone();
    s.app
        .scope(async move || tenancy.create(hotel("acme")).await.unwrap())
        .await;

    s.app
        .command("tenantry:migrate --force --concurrency 1")
        .await
        .assert_failed()
        .assert_output_contains("1 tenants, 1 failed")
        .assert_error_output_contains("acme: migration `2026_03_01_000000_broken` failed");
    s.app
        .command("tenantry:migrate --force umbrella!")
        .await
        .assert_failed()
        .assert_error_output_contains("not a valid tenant id");
}
