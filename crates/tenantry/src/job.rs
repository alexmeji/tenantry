//! Carrying the tenant into background jobs, with any queue.
//!
//! A job is enqueued in one process and runs later, often in another, so the task-local context
//! can't travel with it. What travels is a [`TenantEnvelope`]: the tenant **id** and the job. The
//! worker hands the envelope to [`Tenancy::run_job`](crate::Tenancy::run_job), which reloads the
//! tenant from the store, runs the job in a fresh tenant scope, and ends that scope afterwards.
//!
//! ```no_run
//! # use tenantry::{TenantEnvelope, Tenancy, InMemoryStore, Tenant, TenantId};
//! # #[derive(Clone)] struct Hotel { id: TenantId }
//! # impl Tenant for Hotel { fn id(&self) -> &TenantId { &self.id } }
//! # struct SendInvoice { booking: u64 }
//! # async fn example(tenancy: Tenancy<InMemoryStore<Hotel>>) -> Result<(), Box<dyn std::error::Error>> {
//! // Producer, inside a tenant scope (a request handler, say):
//! let envelope = TenantEnvelope::capture(SendInvoice { booking: 42 })?;
//! // ...serialize it into any queue...
//!
//! // Worker:
//! let result = tenancy
//!     .run_job(envelope, |job| async move {
//!         // Inside the tenant's scope.
//!         send_invoice(job.booking).await
//!     })
//!     .await;
//! # async fn send_invoice(_: u64) {}
//! # Ok(()) }
//! ```
//!
//! A common bug in job systems is setting the tenant when a job starts and never resetting it, so
//! a worker runs the next job as the previous job's tenant. Here each job gets its own scope, and
//! the scope ends with the job: there is no worker-wide tenant to forget to reset.

use crate::context::current;
use crate::error::TenancyError;
use crate::id::TenantId;

/// A job and the id of the tenant it runs for: what goes into the queue.
///
/// Only the id is stored, never tenant data: data serialized at enqueue time can be stale by the
/// time the job runs, so the worker reloads the tenant.
///
/// With the `serde` feature it is `Serialize`/`Deserialize`, and deserializing validates the id.
#[derive(Debug, Clone, PartialEq, Eq)]
#[cfg_attr(feature = "serde", derive(serde::Serialize, serde::Deserialize))]
pub struct TenantEnvelope<J> {
    /// The tenant the job runs for.
    pub tenant: TenantId,
    /// The job.
    pub job: J,
}

impl<J> TenantEnvelope<J> {
    /// Wraps `job` for the tenant in scope.
    ///
    /// # Errors
    ///
    /// [`TenancyError::NoTenant`] or [`TenancyError::CentralScope`] outside a tenant scope: a job
    /// enqueued without a tenant is a bug to catch at the call site, not in the worker.
    pub fn capture(job: J) -> Result<Self, TenancyError> {
        Ok(Self {
            tenant: current()?.id().clone(),
            job,
        })
    }

    /// Wraps `job` for an explicit tenant, for code that runs outside a tenant scope (a
    /// scheduler, an admin command).
    pub fn new(tenant: TenantId, job: J) -> Self {
        Self { tenant, job }
    }
}

/// Why [`Tenancy::run_job`](crate::Tenancy::run_job) didn't run a job.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum JobError {
    /// The tenant no longer exists. Retrying won't help: treat it as a permanent failure.
    #[error("tenant `{0}` no longer exists")]
    TenantGone(TenantId),
    /// Loading the tenant or initializing tenancy failed. May be transient (a store outage) or
    /// deliberate (a maintenance-mode veto); retry according to your queue's policy.
    #[error(transparent)]
    Tenancy(TenancyError),
}

impl JobError {
    /// Whether retrying can't succeed, so the queue should not retry.
    #[must_use]
    pub fn is_permanent(&self) -> bool {
        matches!(self, Self::TenantGone(_))
    }
}
