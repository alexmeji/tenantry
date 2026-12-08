//! Keeps every process's [`CachedStore`] in step with `PgTenantStore`'s tables, through
//! PostgreSQL `LISTEN`/`NOTIFY`.
//!
//! A `CachedStore` forgets tenants deleted in its own process at once, but another process keeps
//! serving them from its cache until the TTL expires. With the triggers in [`TRIGGERS_SQL`],
//! every change to `tenants` or `tenant_domains` (through the store, a migration or plain SQL)
//! sends the tenant's id on the `tenantry_tenants` channel, and [`listen`] makes each process
//! forget it:
//!
//! ```no_run
//! # async fn example(central: sqlx::PgPool) -> Result<(), sqlx::Error> {
//! use std::time::Duration;
//! use tenantry::CachedStore;
//! use tenantry_sqlx::{PgTenantStore, invalidation};
//! # #[derive(Clone, serde::Serialize, serde::Deserialize)]
//! # struct Hotel { id: tenantry::TenantId }
//! # impl tenantry::Tenant for Hotel { fn id(&self) -> &tenantry::TenantId { &self.id } }
//!
//! invalidation::install(&central).await?; // once, or from a migration
//! let store = CachedStore::new(PgTenantStore::<Hotel>::new(central.clone()), Duration::from_secs(300));
//! let _listener = invalidation::listen(&central, store.clone()).await?;
//! # Ok(()) }
//! ```
//!
//! If the listening connection drops, notifications may have been missed, so the whole cache is
//! cleared and the listener reconnects.

use std::time::Duration;

use sqlx::PgPool;
use sqlx::postgres::PgListener;
use tenantry::{CachedStore, TenantId, TenantStore};
use tokio::task::JoinHandle;

/// The channel the triggers notify.
pub const CHANNEL: &str = "tenantry_tenants";

/// Triggers on `PgTenantStore`'s tables that notify [`CHANNEL`] with the tenant id of every
/// changed row. Idempotent. Run it after the store's setup.
pub const TRIGGERS_SQL: &str = "\
CREATE OR REPLACE FUNCTION tenantry_notify_tenant() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        PERFORM pg_notify('tenantry_tenants', OLD.id);
    END IF;
    RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION tenantry_notify_domain() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        PERFORM pg_notify('tenantry_tenants', OLD.tenant_id);
    END IF;
    IF TG_OP <> 'DELETE' THEN
        PERFORM pg_notify('tenantry_tenants', NEW.tenant_id);
    END IF;
    RETURN NULL;
END $$;
DROP TRIGGER IF EXISTS tenantry_tenants_changed ON tenants;
CREATE TRIGGER tenantry_tenants_changed AFTER UPDATE OR DELETE ON tenants
    FOR EACH ROW EXECUTE FUNCTION tenantry_notify_tenant();
DROP TRIGGER IF EXISTS tenantry_domains_changed ON tenant_domains;
CREATE TRIGGER tenantry_domains_changed AFTER INSERT OR UPDATE OR DELETE ON tenant_domains
    FOR EACH ROW EXECUTE FUNCTION tenantry_notify_domain();
";

/// Installs [`TRIGGERS_SQL`].
///
/// # Errors
///
/// Database errors, such as the store's tables not existing yet.
pub async fn install(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::raw_sql(TRIGGERS_SQL).execute(pool).await?;
    Ok(())
}

/// Listens on [`CHANNEL`] and makes `cache` forget each tenant that changes. Runs until the
/// returned task is aborted. It holds one connection of `pool` for as long as it runs.
///
/// # Errors
///
/// If the first `LISTEN` fails. Later connection failures clear the cache and are retried.
pub async fn listen<S>(pool: &PgPool, cache: CachedStore<S>) -> Result<JoinHandle<()>, sqlx::Error>
where
    S: TenantStore,
    S::Tenant: Clone,
{
    let mut listener = PgListener::connect_with(pool).await?;
    listener.listen(CHANNEL).await?;
    Ok(tokio::spawn(async move {
        loop {
            match listener.try_recv().await {
                Ok(Some(notification)) => match TenantId::new(notification.payload()) {
                    Ok(id) => cache.invalidate(&id),
                    // Not one of ours: forget everything rather than guess.
                    Err(_) => cache.clear(),
                },
                Ok(None) => {
                    tracing::warn!(
                        "tenant change listener lost its connection; clearing the cache"
                    );
                    cache.clear();
                }
                Err(err) => {
                    tracing::warn!(
                        error = &err as &dyn std::error::Error,
                        "tenant change listener failed; clearing the cache and retrying"
                    );
                    cache.clear();
                    tokio::time::sleep(Duration::from_secs(1)).await;
                }
            }
        }
    }))
}
