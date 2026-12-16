// Ported from moleculerjs/moleculer src/middleware.js and src/middlewares/timeout.js

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use crate::{ActionHandler, CacheOptions, Context, Error, EventHandler};

/// Action as seen by middlewares.
#[derive(Debug, Clone)]
pub struct ActionDef {
    /// Full action name, e.g. `v2.math.add`.
    pub name: Arc<str>,
    /// Full service name.
    pub service: Arc<str>,
    /// Action timeout, if set.
    pub timeout: Option<Duration>,
    /// Cache settings, if the action is cached.
    pub cache: Option<CacheOptions>,
    /// Params schema, if set.
    pub params: Option<serde_json::Value>,
}

/// Event subscription as seen by middlewares.
#[derive(Debug, Clone)]
pub struct EventDef {
    /// Subscribed event name or pattern.
    pub name: Arc<str>,
    /// Balancing group.
    pub group: Arc<str>,
    /// Full service name.
    pub service: Arc<str>,
}

/// Wraps handlers once, when services are created. Later middlewares wrap earlier ones.
pub trait Middleware: Send + Sync + 'static {
    /// Wraps a local action handler.
    fn local_action(&self, next: ActionHandler, _action: &ActionDef) -> ActionHandler {
        next
    }

    /// Wraps the request sender of a remote action.
    fn remote_action(&self, next: ActionHandler, _action: &ActionDef) -> ActionHandler {
        next
    }

    /// Wraps a local event handler.
    fn local_event(&self, next: EventHandler, _event: &EventDef) -> EventHandler {
        next
    }
}

/// Applies the call, action or broker timeout. The deadline also bounds nested calls.
pub(crate) struct Timeout(pub Option<Duration>);

impl Middleware for Timeout {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.wrap(next, action)
    }

    fn remote_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.wrap(next, action)
    }
}

impl Timeout {
    fn wrap(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let fallback = action.timeout.or(self.0);
        let name = action.name.clone();
        Arc::new(move |mut ctx: Context| {
            let Some(timeout) = ctx.timeout.or(fallback).filter(|t| !t.is_zero()) else {
                return next(ctx);
            };
            ctx.timeout = Some(timeout);
            ctx.deadline.get_or_insert_with(|| Instant::now() + timeout);
            let (name, node_id) = (name.clone(), ctx.node_id.clone());
            let fut = next(ctx);
            Box::pin(async move {
                tokio::time::timeout(timeout, fut)
                    .await
                    .unwrap_or_else(|_| {
                        tracing::warn!(action = %name, "request timed out");
                        Err(Error::request_timeout(&name, &node_id))
                    })
            })
        })
    }
}
