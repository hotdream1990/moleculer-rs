// Ported from moleculerjs/moleculer src/middlewares/bulkhead.js

use std::sync::{
    Arc, OnceLock,
    atomic::{AtomicUsize, Ordering},
};

use serde_json::json;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{
    ActionDef, ActionHandler, Error, EventDef, EventHandler, Middleware, ServiceBroker,
    metrics::Series,
};

/// Limits concurrent runs of each local action and event handler; extra calls wait in a queue.
/// Enable it with [`BrokerBuilder::bulkhead`](crate::BrokerBuilder::bulkhead), or per action
/// with [`Action::bulkhead`](crate::Action::bulkhead) and [`Event::bulkhead`](crate::Event::bulkhead).
///
/// `#[non_exhaustive]`: build it with `Bulkhead::default()` and the setters, or assign a public
/// field on a value. A struct literal, or `..Default::default()`, does not compile outside this
/// crate.
#[derive(Debug, Clone, Copy)]
#[non_exhaustive]
pub struct Bulkhead {
    /// `false` turns it off, e.g. for one action when the broker has it on.
    pub enabled: bool,
    /// Runs at once, per handler.
    pub concurrency: usize,
    /// Waiting calls per handler; more fail with `QueueIsFullError`. `0` means no limit.
    pub max_queue_size: usize,
}

impl Default for Bulkhead {
    fn default() -> Self {
        Self {
            enabled: true,
            concurrency: 10,
            max_queue_size: 100,
        }
    }
}

impl Bulkhead {
    /// Turns the bulkhead on or off, e.g. for one action when the broker has it on. Default: on.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Sets the runs at once, per handler. Default: 10.
    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Sets the waiting calls per handler; more fail with `QueueIsFullError`. `0` means no
    /// limit. Default: 100.
    pub fn max_queue_size(mut self, max_queue_size: usize) -> Self {
        self.max_queue_size = max_queue_size;
        self
    }
}

impl Middleware for Bulkhead {
    // The action's own bulkhead replaces the broker's, as in Moleculer.
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let opts = action.bulkhead.unwrap_or(*self);
        if !opts.enabled {
            return next;
        }
        let gate = Gate::new(&opts, false, &action.name, &action.service);
        let name = action.name.clone();
        Arc::new(move |ctx| {
            let (gate, next, name) = (gate.clone(), next.clone(), name.clone());
            Box::pin(async move {
                let Some(_slot) = gate.enter(&ctx.broker).await else {
                    let data = json!({ "action": &*name, "nodeID": &*ctx.node_id });
                    return Err(Error::queue_is_full(data));
                };
                next(ctx).await
            })
        })
    }

    fn local_event(&self, next: EventHandler, event: &EventDef) -> EventHandler {
        let opts = event.bulkhead.unwrap_or(*self);
        if !opts.enabled {
            return next;
        }
        let gate = Gate::new(&opts, true, &event.name, &event.service);
        let service = event.service.clone();
        Arc::new(move |ctx| {
            let (gate, next, service) = (gate.clone(), next.clone(), service.clone());
            Box::pin(async move {
                let Some(_slot) = gate.enter(&ctx.broker).await else {
                    let event = ctx.event.as_ref().map(|e| &*e.name);
                    let data =
                        json!({ "event": event, "service": &*service, "nodeID": &*ctx.node_id });
                    return Err(Error::queue_is_full(data));
                };
                next(ctx).await
            })
        })
    }
}

#[derive(Clone)]
struct Gate(Arc<GateState>);

struct GateState {
    slots: Arc<Semaphore>,
    queued: AtomicUsize,
    inflight: AtomicUsize,
    max_queue: usize,
    /// Event handler gate rather than action gate: picks the metrics and their labels.
    event: bool,
    name: Arc<str>,
    service: Arc<str>,
    /// In-flight and queue size series, resolved on first use; `None` without metrics.
    series: OnceLock<Option<[Arc<Series>; 2]>>,
}

impl Gate {
    fn new(opts: &Bulkhead, event: bool, name: &Arc<str>, service: &Arc<str>) -> Self {
        Self(Arc::new(GateState {
            // The semaphore panics above its maximum, e.g. on `usize::MAX` for no limit.
            slots: Arc::new(Semaphore::new(
                opts.concurrency.clamp(1, Semaphore::MAX_PERMITS),
            )),
            queued: AtomicUsize::new(0),
            inflight: AtomicUsize::new(0),
            max_queue: opts.max_queue_size,
            event,
            name: name.clone(),
            service: service.clone(),
            series: OnceLock::new(),
        }))
    }

    /// Waits for a slot; `None` when the queue is full.
    async fn enter(&self, broker: &ServiceBroker) -> Option<Slot> {
        let state = &self.0;
        state.series.get_or_init(|| state.resolve(broker));
        if let Ok(permit) = state.slots.clone().try_acquire_owned() {
            return Some(self.slot(permit));
        }
        let waiting = state.queued.fetch_add(1, Ordering::AcqRel);
        let _queued = Queued(self.clone());
        if state.max_queue > 0 && waiting >= state.max_queue {
            return None;
        }
        state.publish();
        let permit = state.slots.clone().acquire_owned().await.ok()?;
        Some(self.slot(permit))
    }

    fn slot(&self, permit: OwnedSemaphorePermit) -> Slot {
        self.0.inflight.fetch_add(1, Ordering::AcqRel);
        self.0.publish();
        Slot {
            _permit: permit,
            gate: self.clone(),
        }
    }
}

impl GateState {
    fn resolve(&self, broker: &ServiceBroker) -> Option<[Arc<Series>; 2]> {
        let fault = &broker.metrics()?.core().fault;
        let (inflight, queue, key) = match self.event {
            true => (&fault.event_inflight, &fault.event_queue, "event"),
            false => (&fault.request_inflight, &fault.request_queue, "action"),
        };
        let labels = [(key, &*self.name), ("service", &*self.service)];
        Some([inflight.series(&labels), queue.series(&labels)])
    }

    fn publish(&self) {
        if let Some(Some([inflight, queue])) = self.series.get() {
            inflight.set(self.inflight.load(Ordering::Acquire) as f64);
            queue.set(self.queued.load(Ordering::Acquire) as f64);
        }
    }
}

/// A running handler; frees its slot on drop.
struct Slot {
    _permit: OwnedSemaphorePermit,
    gate: Gate,
}

impl Drop for Slot {
    fn drop(&mut self) {
        self.gate.0.inflight.fetch_sub(1, Ordering::AcqRel);
        self.gate.0.publish();
    }
}

/// Leaves the queue on drop, also when the caller times out.
struct Queued(Gate);

impl Drop for Queued {
    fn drop(&mut self) {
        self.0.0.queued.fetch_sub(1, Ordering::AcqRel);
        self.0.0.publish();
    }
}
