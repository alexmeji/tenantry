//! The `tenantry:migrate` console command.

use laravel::console::{Console, clap};
use laravel::container::Inject;
use tenantry::TenantId;

use crate::{MigrationOutcome, TenantFleet};

/// Run the pending tenant migrations, for every tenant or for the ones named.
#[derive(clap::Parser, Debug)]
#[command(name = "tenantry:migrate")]
pub struct MigrateTenants {
    /// The tenants to migrate. Every tenant if none is given.
    tenants: Vec<String>,
    /// How many tenants migrate at once.
    #[arg(long, default_value_t = 4)]
    concurrency: usize,
    /// Keep starting tenants after one fails.
    #[arg(long)]
    continue_on_error: bool,
    /// Run in production without asking.
    #[arg(long)]
    force: bool,
}

#[laravel::console::command]
impl MigrateTenants {
    async fn handle(
        self,
        console: &mut Console,
        fleet: Inject<TenantFleet>,
    ) -> laravel::Result<u8> {
        if laravel::config().app.env.is_production() && !self.force {
            console.error(
                "The application is in production: run again with --force to migrate the tenants.",
            );
            return Ok(1);
        }
        let mut only = Vec::with_capacity(self.tenants.len());
        for tenant in &self.tenants {
            match tenant.parse::<TenantId>() {
                Ok(id) => only.push(id),
                Err(err) => {
                    console.error(format!("`{tenant}` is not a valid tenant id: {err}"));
                    return Ok(1);
                }
            }
        }

        let outcomes = fleet
            .migrate(only, self.concurrency, self.continue_on_error)
            .await
            .map_err(|err| laravel::Error::msg(format!("listing the tenants failed: {err}")))?;

        let mut failed = 0;
        for (id, outcome) in &outcomes {
            match outcome {
                MigrationOutcome::Migrated(ran) if ran.is_empty() => {
                    console.line(format!("{id}: nothing to migrate"));
                }
                MigrationOutcome::Migrated(ran) => {
                    console.line(format!("{id}: {} migrated", ran.join(", ")));
                }
                MigrationOutcome::Failed(err) => {
                    failed += 1;
                    console.error(format!("{id}: {err}"));
                }
                MigrationOutcome::Skipped => console.warn(format!("{id}: skipped")),
            }
        }
        console.line(format!("{} tenants, {failed} failed", outcomes.len()));
        Ok(u8::from(failed > 0))
    }
}
