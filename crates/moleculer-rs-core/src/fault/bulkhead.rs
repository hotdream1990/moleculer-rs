// Ported from moleculerjs/moleculer src/middlewares/bulkhead.js

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use serde_json::json;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{ActionDef, ActionHandler, Error, EventDef, EventHandler, Middleware};

/// Limits concurrent runs of each local action and event handler; extra calls wait in a queue.
/// Enable it with [`BrokerBuilder::bulkhead`](crate::BrokerBuilder::bulkhead), or per action
/// with [`Action::bulkhead`](crate::Action::bulkhead) and [`Event::bulkhead`](crate::Event::bulkhead).
#[derive(Debug, Clone, Copy)]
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

impl Middleware for Bulkhead {
    // The action's own bulkhead replaces the broker's, as in Moleculer.
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let opts = action.bulkhead.unwrap_or(*self);
        if !opts.enabled {
            return next;
        }
        let gate = Gate::new(&opts);
        let name = action.name.clone();
        Arc::new(move |ctx| {
            let (gate, next, name) = (gate.clone(), next.clone(), name.clone());
            Box::pin(async move {
                let Some(_permit) = gate.enter().await else {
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
        let gate = Gate::new(&opts);
        let service = event.service.clone();
        Arc::new(move |ctx| {
            let (gate, next, service) = (gate.clone(), next.clone(), service.clone());
            Box::pin(async move {
                let Some(_permit) = gate.enter().await else {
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
struct Gate {
    slots: Arc<Semaphore>,
    queued: Arc<AtomicUsize>,
    max_queue: usize,
}

impl Gate {
    fn new(opts: &Bulkhead) -> Self {
        Self {
            slots: Arc::new(Semaphore::new(opts.concurrency.max(1))),
            queued: Arc::default(),
            max_queue: opts.max_queue_size,
        }
    }

    /// Waits for a slot; `None` when the queue is full.
    async fn enter(&self) -> Option<OwnedSemaphorePermit> {
        if let Ok(permit) = self.slots.clone().try_acquire_owned() {
            return Some(permit);
        }
        let waiting = self.queued.fetch_add(1, Ordering::AcqRel);
        let _queued = Queued(self.queued.clone());
        if self.max_queue > 0 && waiting >= self.max_queue {
            return None;
        }
        self.slots.clone().acquire_owned().await.ok()
    }
}

/// Leaves the queue on drop, also when the caller times out.
struct Queued(Arc<AtomicUsize>);

impl Drop for Queued {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}
