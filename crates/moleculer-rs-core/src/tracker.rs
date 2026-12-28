// Ported from moleculerjs/moleculer src/middlewares/context-tracker.js

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use tokio::sync::Notify;

use crate::{ActionDef, ActionHandler, Context, EventDef, EventHandler, Middleware};

/// Local key of the per-call `tracking` option; overrides the broker setting.
pub(crate) const TRACKING_KEY: &str = "$tracking";

/// Running contexts of one service, or of the broker (outgoing remote requests).
#[derive(Default)]
pub(crate) struct Counter {
    active: AtomicUsize,
    idle: Notify,
}

/// Decrements the count when the handler future ends, also on cancel.
pub(crate) struct Running(Arc<Counter>);

impl Drop for Running {
    fn drop(&mut self) {
        if self.0.active.fetch_sub(1, Ordering::AcqRel) == 1 {
            self.0.idle.notify_waiters();
        }
    }
}

impl Counter {
    fn enter(self: &Arc<Self>) -> Running {
        self.active.fetch_add(1, Ordering::AcqRel);
        Running(self.clone())
    }

    /// Waits until nothing runs; `false` if `timeout` passed first.
    async fn drained(&self, timeout: Duration) -> bool {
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

/// Counts running local requests and events per service, outgoing remote requests per broker
/// and incoming remote requests not answered yet, so `stop` can wait for them.
#[derive(Default)]
pub(crate) struct Tracker {
    broker: Arc<Counter>,
    answers: Arc<Counter>,
    services: Mutex<HashMap<Arc<str>, Arc<Counter>>>,
}

impl Tracker {
    fn service(&self, name: &Arc<str>) -> Arc<Counter> {
        let mut services = self.services.lock().unwrap_or_else(|e| e.into_inner());
        services.entry(name.clone()).or_default().clone()
    }

    /// Waits for the contexts of a service (`serviceStopping`).
    pub async fn drained_service(&self, name: &str, timeout: Duration) -> bool {
        let counter = {
            let services = self.services.lock().unwrap_or_else(|e| e.into_inner());
            services.get(name).cloned()
        };
        match counter {
            Some(counter) => counter.drained(timeout).await,
            None => true,
        }
    }

    /// Held for an incoming request until its `RES` is sent: the handler ends before that.
    pub fn answering(&self) -> Running {
        self.answers.enter()
    }

    /// Waits for the answers of the incoming remote requests to be sent.
    pub async fn drained_answers(&self, timeout: Duration) -> bool {
        self.answers.drained(timeout).await
    }

    /// Waits for the outgoing remote requests (`stopping`).
    pub async fn drained_broker(&self, timeout: Duration) -> bool {
        self.broker.drained(timeout).await
    }
}

/// The per-call `tracking` option, when it turns tracking off.
fn skipped(ctx: &Context) -> bool {
    matches!(
        ctx.local(TRACKING_KEY),
        Some(serde_json::Value::Bool(false))
    )
}

fn track_action(counter: Arc<Counter>, next: ActionHandler) -> ActionHandler {
    Arc::new(move |ctx| {
        if skipped(&ctx) {
            return next(ctx);
        }
        let running = counter.enter();
        let fut = next(ctx);
        Box::pin(async move {
            let _running = running;
            fut.await
        })
    })
}

/// The middleware side of [`Tracker`].
pub(crate) struct Tracking(pub Arc<Tracker>);

impl Middleware for Tracking {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        track_action(self.0.service(&action.service), next)
    }

    fn remote_action(&self, next: ActionHandler, _action: &ActionDef) -> ActionHandler {
        track_action(self.0.broker.clone(), next)
    }

    fn local_event(&self, next: EventHandler, event: &EventDef) -> EventHandler {
        let counter = self.0.service(&event.service);
        Arc::new(move |ctx| {
            if skipped(&ctx) {
                return next(ctx);
            }
            let running = counter.enter();
            let fut = next(ctx);
            Box::pin(async move {
                let _running = running;
                fut.await
            })
        })
    }
}
