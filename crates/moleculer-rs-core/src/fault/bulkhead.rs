// Ported from moleculerjs/moleculer src/middlewares/bulkhead.js

use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};

use crate::{ActionDef, ActionHandler, Error, EventDef, EventHandler, Middleware};

/// Limits concurrent runs of each local action and event handler; extra calls wait in a queue.
/// Enable it with [`BrokerBuilder::bulkhead`](crate::BrokerBuilder::bulkhead).
#[derive(Debug, Clone, Copy)]
pub struct Bulkhead {
    /// Runs at once, per handler.
    pub concurrency: usize,
    /// Waiting calls per handler; more fail with `QueueIsFullError`. `0` means no limit.
    pub max_queue_size: usize,
}

impl Default for Bulkhead {
    fn default() -> Self {
        Self {
            concurrency: 10,
            max_queue_size: 100,
        }
    }
}

impl Middleware for Bulkhead {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let gate = Gate::new(self);
        let name = action.name.clone();
        Arc::new(move |ctx| {
            let (gate, next, name) = (gate.clone(), next.clone(), name.clone());
            Box::pin(async move {
                let Some(_permit) = gate.enter().await else {
                    return Err(Error::queue_is_full(&name, &ctx.node_id));
                };
                next(ctx).await
            })
        })
    }

    fn local_event(&self, next: EventHandler, event: &EventDef) -> EventHandler {
        let gate = Gate::new(self);
        let name = event.name.clone();
        Arc::new(move |ctx| {
            let (gate, next, name) = (gate.clone(), next.clone(), name.clone());
            Box::pin(async move {
                let Some(_permit) = gate.enter().await else {
                    return Err(Error::queue_is_full(&name, &ctx.node_id));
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
