// Ported from moleculerjs/moleculer src/middlewares/context-tracker.js

use std::{
    sync::{
        Arc,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::sync::Notify;

use crate::{ActionDef, ActionHandler, EventDef, EventHandler, Middleware};

/// Counts running local requests and events, so `stop` can wait for them.
#[derive(Default)]
pub(crate) struct Tracker {
    active: AtomicUsize,
    idle: Notify,
}

/// Decrements the count when the handler future ends, also on cancel.
struct Running(Arc<Tracker>);

impl Drop for Running {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

impl Tracker {
    fn enter(self: &Arc<Self>) -> Running {
        self.active.fetch_add(1, Ordering::AcqRel);
        Running(self.clone())
    }

    /// Waits until nothing runs; `false` if `timeout` passed first.
    pub async fn drained(&self, timeout: Duration) -> bool {
        let wait = async {
            loop {
                let idle = self.idle.notified();
                if self.active.load(Ordering::Acquire) == 0 {
                    return;
                }
                idle.await;
            }
        };
        tokio::time::timeout(timeout, wait).await.is_ok()
    }
}

/// The middleware side of [`Tracker`].
pub(crate) struct Tracking(pub Arc<Tracker>);

impl Middleware for Tracking {
    fn local_action(&self, next: ActionHandler, _action: &ActionDef) -> ActionHandler {
        let tracker = self.0.clone();
        Arc::new(move |ctx| {
            let running = tracker.enter();
            let fut = next(ctx);
            Box::pin(async move {
                let _running = running;
                fut.await
            })
        })
    }

    fn local_event(&self, next: EventHandler, _event: &EventDef) -> EventHandler {
        let tracker = self.0.clone();
        Arc::new(move |ctx| {
            let running = tracker.enter();
            let fut = next(ctx);
            Box::pin(async move {
                let _running = running;
                fut.await
            })
        })
    }
}
