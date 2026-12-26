// Ported from moleculerjs/moleculer src/middlewares/error-handler.js and
// ServiceBroker.errorHandler

use std::{future::Future, sync::Arc};

use serde_json::Value;

use crate::{
    ActionDef, ActionHandler, BoxFuture, Context, Error, EventDef, EventHandler, Middleware, Result,
};

/// The broker's global error handler; see [`BrokerBuilder::error_handler`](crate::BrokerBuilder::error_handler).
pub(crate) type ErrorHandler =
    Arc<dyn Fn(Error, ErrorInfo) -> BoxFuture<Result<Value>> + Send + Sync>;

/// Where an error happened, as the `info` argument of Moleculer's `errorHandler`.
///
/// The handler runs for errors of actions and event handlers. Unlike Moleculer's, it does not
/// see a call that found no endpoint (`ServiceNotFoundError`, `ServiceNotAvailableError`).
#[derive(Clone)]
#[non_exhaustive]
pub struct ErrorInfo {
    /// Context of the failed request or event, as it was when the handler started.
    pub ctx: Context,
    /// Full name of the service.
    pub service: Arc<str>,
    /// Full name of the failed action; `None` for an event handler.
    pub action: Option<Arc<str>>,
    /// Name of the failed event subscription; `None` for an action.
    pub event: Option<Arc<str>>,
}

/// Boxes a handler closure into an [`ErrorHandler`].
pub(crate) fn boxed<F, Fut>(handler: F) -> ErrorHandler
where
    F: Fn(Error, ErrorInfo) -> Fut + Send + Sync + 'static,
    Fut: Future<Output = Result<Value>> + Send + 'static,
{
    Arc::new(move |err, info| Box::pin(handler(err, info)))
}

/// Passes the errors of local actions, remote actions and local event handlers to the
/// broker's error handler. What it returns replaces the failed result: a value swallows the
/// error, an error is raised further. Installed only when a handler is set.
///
/// Retries and fallbacks run around the handlers (see `call`), so the handler sees every
/// failed attempt, not only the last one.
pub(crate) struct ErrorHandlerMiddleware(pub ErrorHandler);

impl Middleware for ErrorHandlerMiddleware {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.wrap_action(next, action)
    }

    fn remote_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.wrap_action(next, action)
    }

    fn local_event(&self, next: EventHandler, event: &EventDef) -> EventHandler {
        let handler = self.0.clone();
        let (service, name) = (event.service.clone(), event.name.clone());
        Arc::new(move |ctx: Context| {
            // The handler takes the context, so it is copied for the error case.
            let info = ErrorInfo {
                ctx: ctx.clone(),
                service: service.clone(),
                action: None,
                event: Some(name.clone()),
            };
            let (fut, handler) = (next(ctx), handler.clone());
            Box::pin(async move {
                match fut.await {
                    Ok(()) => Ok(()),
                    Err(err) => {
                        tracing::debug!(event = ?info.event, service = %info.service, %err, "event handler failed");
                        handler(err, info).await.map(|_| ())
                    }
                }
            })
        })
    }
}

impl ErrorHandlerMiddleware {
    fn wrap_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        let handler = self.0.clone();
        let (service, name) = (action.service.clone(), action.name.clone());
        Arc::new(move |ctx: Context| {
            let info = ErrorInfo {
                ctx: ctx.clone(),
                service: service.clone(),
                action: Some(name.clone()),
                event: None,
            };
            let (fut, handler) = (next(ctx), handler.clone());
            Box::pin(async move {
                match fut.await {
                    Ok(value) => Ok(value),
                    Err(err) => {
                        tracing::debug!(action = ?info.action, %err, "request is rejected");
                        handler(err, info).await
                    }
                }
            })
        })
    }
}
