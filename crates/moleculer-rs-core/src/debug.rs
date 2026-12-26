//! `Debug` of the public types. It names things and counts them: params, meta, headers,
//! payloads and settings are left out, as they can hold secrets.

use std::fmt::{Debug, Formatter, Result};

use crate::{
    Action, CallRequest, Cluster, ConsoleExporter, Context, ErrorInfo, Event, EventExporter,
    EventExporterOptions, EventRequest, Fake, Reply, Service, ServiceBroker, Span, Tracer, Tracing,
    TransitLogger,
    cacher::Unlock,
    metrics::{CacherMetrics, CacherTimer, Series},
};

macro_rules! opaque {
    ($($name:ident),+) => {$(
        impl Debug for $name {
            fn fmt(&self, f: &mut Formatter<'_>) -> Result {
                f.debug_struct(stringify!($name)).finish_non_exhaustive()
            }
        }
    )+};
}

opaque!(
    CacherMetrics,
    CacherTimer,
    Cluster,
    ConsoleExporter,
    EventExporter,
    Fake,
    Series,
    Span,
    Tracer,
    Unlock
);

impl<T> Debug for Reply<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Reply").finish_non_exhaustive()
    }
}

impl<T> Debug for TransitLogger<T> {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("TransitLogger").finish_non_exhaustive()
    }
}

impl Debug for ServiceBroker {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        let mut out = f.debug_struct("ServiceBroker");
        out.field("node_id", &self.node_id())
            .field("namespace", &self.options().namespace)
            .field("started", &self.is_started());
        // Not waited for: the caller may hold the lock.
        if let Ok(services) = self.0.services.try_lock() {
            out.field("services", &services.len());
        }
        out.finish_non_exhaustive()
    }
}

impl Debug for Context {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Context")
            .field("id", &self.id)
            .field("request_id", &self.request_id)
            .field("node_id", &self.node_id)
            .field("action", &self.action)
            .field("event", &self.event.as_ref().map(|e| &e.name))
            .field("service", &self.service)
            .field("caller", &self.caller)
            .field("level", &self.level)
            .finish_non_exhaustive()
    }
}

impl Debug for Service {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Service")
            .field("name", &self.name)
            .field("version", &self.version)
            .field("actions", &self.actions.len())
            .field("events", &self.events.len())
            .finish_non_exhaustive()
    }
}

impl Debug for Action {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Action")
            .field("name", &self.name)
            .field("visibility", &self.visibility)
            .field("timeout", &self.timeout)
            .finish_non_exhaustive()
    }
}

impl Debug for Event {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Event")
            .field("name", &self.name)
            .field("group", &self.group)
            .finish_non_exhaustive()
    }
}

impl Debug for ErrorInfo {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("ErrorInfo")
            .field("service", &self.service)
            .field("action", &self.action)
            .field("event", &self.event)
            .field("ctx", &self.ctx)
            .finish()
    }
}

impl Debug for CallRequest {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("CallRequest")
            .field("action", &self.action)
            .finish_non_exhaustive()
    }
}

impl Debug for EventRequest {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("EventRequest")
            .field("event", &self.event)
            .finish_non_exhaustive()
    }
}

impl Debug for Tracing {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("Tracing")
            .field("actions", &self.actions)
            .field("events", &self.events)
            .field("exporters", &self.exporters.len())
            .finish_non_exhaustive()
    }
}

impl Debug for EventExporterOptions {
    fn fmt(&self, f: &mut Formatter<'_>) -> Result {
        f.debug_struct("EventExporterOptions")
            .field("event_name", &self.event_name)
            .field("broadcast", &self.broadcast)
            .field("groups", &self.groups)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}
