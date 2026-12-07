#![allow(dead_code, unreachable_pub, clippy::unwrap_used)]

use std::sync::{Arc, Mutex};

use tenantry::{
    Bootstrapper, BoxError, ContextBuilder, InMemoryStore, Listener, TenancyEvent, Tenant,
    TenantContext, TenantId,
};

#[derive(Clone, Debug)]
pub struct Hotel {
    pub id: TenantId,
    pub name: String,
}

impl Tenant for Hotel {
    fn id(&self) -> &TenantId {
        &self.id
    }
}

pub fn id(s: &str) -> TenantId {
    TenantId::new(s).unwrap()
}

pub fn hotel(s: &str) -> Hotel {
    Hotel {
        id: id(s),
        name: format!("Hotel {s}"),
    }
}

pub fn store(ids: &[&str]) -> InMemoryStore<Hotel> {
    InMemoryStore::with_tenants(ids.iter().map(|s| hotel(s)))
}

/// Records a trace of what happened, shared between bootstrappers and listeners.
#[derive(Clone, Default, Debug)]
pub struct Trace(Arc<Mutex<Vec<String>>>);

impl Trace {
    pub fn push(&self, entry: impl Into<String>) {
        self.0.lock().unwrap().push(entry.into());
    }

    pub fn entries(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

/// A bootstrapper that records its calls, and fails if told to.
pub struct Recording {
    pub name: &'static str,
    pub trace: Trace,
    pub fail: bool,
}

/// What a `Recording` bootstrapper inserts into the context.
pub struct Marker(pub &'static str);

impl Bootstrapper for Recording {
    async fn bootstrap(&self, ctx: &mut ContextBuilder) -> Result<(), BoxError> {
        self.trace
            .push(format!("bootstrap {} {}", self.name, ctx.id()));
        if self.fail {
            return Err("boom".into());
        }
        ctx.insert(Marker(self.name));
        Ok(())
    }

    async fn revert(&self, ctx: &TenantContext) {
        self.trace
            .push(format!("revert {} {}", self.name, ctx.id()));
    }
}

/// A listener that records every event, and rejects the ones named in `reject`.
pub struct EventLog {
    pub trace: Trace,
    pub reject: &'static [&'static str],
}

impl Listener for EventLog {
    async fn handle(&self, event: &TenancyEvent<'_>) -> Result<(), BoxError> {
        let extra = match event {
            TenancyEvent::Ending { reason, .. } | TenancyEvent::Ended { reason, .. } => {
                format!(" {reason:?}")
            }
            _ => String::new(),
        };
        self.trace.push(format!(
            "event {} {}{extra}",
            event.name(),
            event.tenant_id()
        ));
        if self.reject.contains(&event.name()) {
            return Err(format!("rejected {}", event.name()).into());
        }
        Ok(())
    }
}
