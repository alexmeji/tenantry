//! Milestone 1: the tenantry core on its own, with no web framework or database.
//!
//! Shows tenant creation, running code as a tenant, a bootstrapper preparing a tenant-scoped
//! resource, lifecycle events, propagation into spawned tasks, and the fail-closed behaviour.
//!
//! Run with: `cargo run -p tenantry-examples --bin core_only`

use std::time::Duration;

use tenantry::{
    Bootstrapper, BoxError, ContextBuilder, InMemoryStore, Listener, Tenancy, TenancyError,
    TenancyEvent, Tenant, TenantId,
};

/// Your tenant type.
#[derive(Clone)]
struct Hotel {
    id: TenantId,
    name: String,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

/// A tenant-scoped resource: the key prefix this tenant's cache entries use.
struct CachePrefix(String);

/// Prepares the [`CachePrefix`] for each tenant.
struct CacheBootstrapper;

impl Bootstrapper for CacheBootstrapper {
    async fn bootstrap(&self, ctx: &mut ContextBuilder) -> Result<(), BoxError> {
        ctx.insert(CachePrefix(format!("tenant:{}:", ctx.id())));
        Ok(())
    }
}

/// Logs lifecycle events.
struct EventLogger;

impl Listener for EventLogger {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        tracing::info!(event = event.name(), tenant = %event.tenant_id(), "lifecycle event");
        Ok(())
    }
}

/// Deep inside the application: no tenant parameter, it reads the current one.
async fn greet() -> Result<String, TenancyError> {
    let ctx = tenantry::current()?;
    let hotel = ctx.tenant::<Hotel>()?;
    let prefix = &ctx.get::<CachePrefix>()?.0;
    Ok(format!("Welcome to {} (cache prefix {prefix})", hotel.name))
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();

    let tenancy = Tenancy::builder(InMemoryStore::<Hotel>::new())
        .bootstrapper(CacheBootstrapper)
        .listener(EventLogger)
        .build();

    // Create two tenants.
    for (id, name) in [("acme", "Acme Resort"), ("globex", "Globex Inn")] {
        tenancy
            .create(Hotel {
                id: id.parse()?,
                name: name.into(),
            })
            .await?;
    }

    // Run code as each tenant.
    for id in ["acme", "globex"] {
        let greeting = tenancy.run_by_id(&id.parse()?, greet()).await??;
        tracing::info!("{greeting}");
    }

    // Spawned work: tokio::spawn loses the tenant (and fails closed), tenantry::spawn keeps it.
    let acme: TenantId = "acme".parse()?;
    tenancy
        .run_by_id(&acme, async {
            let lost = tokio::spawn(greet()).await;
            tracing::info!(?lost, "tokio::spawn: no tenant in the child task");

            let kept = tenantry::spawn(async {
                tokio::time::sleep(Duration::from_millis(10)).await;
                greet().await
            })
            .await;
            tracing::info!(?kept, "tenantry::spawn: same tenant in the child task");
        })
        .await?;

    // Outside any tenant scope, tenant code fails instead of guessing.
    match greet().await {
        Err(TenancyError::NoTenant) => tracing::info!("outside a scope: NoTenant, as expected"),
        other => return Err(format!("expected NoTenant, got {other:?}").into()),
    }

    // Unknown tenants are rejected.
    let ghost: TenantId = "ghost".parse()?;
    assert!(matches!(
        tenancy.run_by_id(&ghost, greet()).await,
        Err(TenancyError::NotFound)
    ));
    tracing::info!("unknown tenant: NotFound");

    Ok(())
}
