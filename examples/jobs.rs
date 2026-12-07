//! Milestone 4: carrying the tenant into background jobs.
//!
//! A request handler enqueues jobs. The queue here is a channel of JSON strings, standing in for
//! Redis, SQS or any other queue. A worker task runs each job in a fresh scope for its tenant.
//!
//! Shown along the way:
//!
//! - the envelope carries the tenant id, never tenant data, and the worker reloads the tenant;
//! - consecutive jobs on the same worker never share a tenant;
//! - a job for a deleted tenant is a permanent failure (don't retry);
//! - a payload with a forged, malformed tenant id is rejected when it is deserialized.
//!
//! Needs no database: `cargo run -p tenantry-examples --bin jobs`

// Printing is the point of an example; the workspace lint targets library code.
#![allow(clippy::print_stdout)]

use serde::{Deserialize, Serialize};
use tenantry::{BoxError, InMemoryStore, Tenancy, TenantEnvelope, TenantId, TenantStore};
use tokio::sync::mpsc;

#[derive(Clone)]
struct Hotel {
    id: TenantId,
    name: String,
}

impl tenantry::Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

/// A job: plain data, with no tenant in it.
#[derive(Debug, Serialize, Deserialize)]
struct SendInvoice {
    booking: u64,
}

async fn send_invoice(job: SendInvoice) -> String {
    // Inside the job's tenant scope, like a request handler.
    let hotel =
        tenantry::current_tenant::<Hotel>().map_or_else(|err| err.to_string(), |h| h.name.clone());
    format!("invoice for booking {} sent by {hotel}", job.booking)
}

#[tokio::main]
async fn main() -> Result<(), BoxError> {
    let store = InMemoryStore::with_tenants([
        Hotel {
            id: "acme".parse()?,
            name: "Acme Resort".into(),
        },
        Hotel {
            id: "globex".parse()?,
            name: "Globex Inn".into(),
        },
    ]);
    let tenancy = Tenancy::builder(store.clone()).build();
    let (queue, mut inbox) = mpsc::unbounded_channel::<String>();

    // Producers: code running as a tenant (a request handler, say) captures the current tenant.
    for (tenant, booking) in [("acme", 1), ("globex", 2), ("acme", 3)] {
        let queue = queue.clone();
        let hotel = store.find(&tenant.parse()?).await?.ok_or("missing")?;
        tenancy
            .run(hotel, async move {
                let envelope = TenantEnvelope::capture(SendInvoice { booking })?;
                queue.send(serde_json::to_string(&envelope)?)?;
                Ok::<_, BoxError>(())
            })
            .await??;
    }
    // One more job for globex, which the worker will find deleted (with booking 2).
    queue.send(serde_json::to_string(&TenantEnvelope::new(
        "globex".parse()?,
        SendInvoice { booking: 4 },
    ))?)?;
    // A forged payload: not a valid tenant id.
    queue.send(r#"{"tenant":"../../etc","job":{"booking":5}}"#.to_owned())?;
    drop(queue);
    println!("queued 5 jobs\n");

    let worker = tokio::spawn({
        let tenancy = tenancy.clone();
        async move {
            let mut first_run = true;
            while let Some(payload) = inbox.recv().await {
                if first_run {
                    // Deleted between enqueueing and running.
                    tenancy.store().delete(&"globex".parse()?).await?;
                    first_run = false;
                }
                let envelope: TenantEnvelope<SendInvoice> = match serde_json::from_str(&payload) {
                    Ok(envelope) => envelope,
                    Err(err) => {
                        println!("rejected payload: {err}");
                        continue;
                    }
                };
                match tenancy.run_job(envelope, send_invoice).await {
                    Ok(message) => println!("{message}"),
                    Err(err) if err.is_permanent() => println!("dropped job: {err}"),
                    Err(err) => println!("retry later: {err}"),
                }
                // Between jobs, the worker has no tenant.
                assert!(tenantry::current().is_err());
            }
            Ok::<_, BoxError>(())
        }
    });
    worker.await??;
    Ok(())
}
