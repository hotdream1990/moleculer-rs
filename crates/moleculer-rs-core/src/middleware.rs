// Ported from moleculerjs/moleculer src/middleware.js and src/middlewares/timeout.js

use std::{
    sync::Arc,
    time::{Duration, Instant},
};

use serde_json::{Map, Value};

use crate::{
    ActionHandler, BoxFuture, Bulkhead, CacheOptions, CallOptions, CircuitBreaker, Context, Error,
    EventHandler, EventOptions, HandlerTracing, Result, RetryPolicy, ServiceBroker, Strategy,
    Version,
};

/// An outgoing call, as [`Middleware::call`] sees it.
#[non_exhaustive]
pub struct CallRequest {
    /// Action name.
    pub action: String,
    /// Params.
    pub params: Value,
    /// Call options; add meta or headers here.
    pub opts: CallOptions,
    /// Context the call is made from, if any.
    pub parent: Option<Context>,
}

/// Makes an outgoing call; what [`Middleware::call`] wraps.
pub type CallHandler = Arc<dyn Fn(CallRequest) -> BoxFuture<Result<Value>> + Send + Sync>;

/// An outgoing event, as [`Middleware::emit`], [`Middleware::broadcast`] and
/// [`Middleware::broadcast_local`] see it.
#[non_exhaustive]
pub struct EventRequest {
    /// Event name.
    pub event: String,
    /// Payload.
    pub data: Value,
    /// Event options; add meta or headers here.
    pub opts: EventOptions,
    /// Context the event is sent from, if any.
    pub parent: Option<Context>,
}

/// Sends an outgoing event; what [`Middleware::emit`] and [`Middleware::broadcast`] wrap.
pub type EmitHandler = Arc<dyn Fn(EventRequest) -> BoxFuture<Result<()>> + Send + Sync>;

/// Action as seen by middlewares.
#[derive(Debug, Clone)]
#[non_exhaustive]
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
    /// Who may call it.
    pub visibility: Visibility,
    /// Bulkhead of this action, replacing the broker's.
    pub bulkhead: Option<Bulkhead>,
    /// Retry policy of this action, replacing the broker's.
    pub retry_policy: Option<RetryPolicy>,
    /// Circuit breaker of this action, replacing the broker's.
    pub circuit_breaker: Option<CircuitBreaker>,
    /// Tracing of this action, replacing the broker's tags.
    pub tracing: Option<HandlerTracing>,
    /// The action's `rest` property, for API gateways' `autoAliases`.
    pub rest: Option<Value>,
    /// Custom properties of the action schema, published as is.
    pub props: Map<String, Value>,
    /// Balancing strategy of this action, in place of the broker's.
    pub strategy: Option<Strategy>,
    /// `bulkhead`, `retryPolicy` and `circuitBreaker` as declared, with only the fields that
    /// were set, published as they are; a remote action's, as its node published them.
    pub published: Map<String, Value>,
}

/// Who may call an action, as Moleculer's `visibility`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum Visibility {
    /// Callable from any node, and published by API gateways. The default.
    #[default]
    Published,
    /// Callable from any node, but not published by API gateways.
    Public,
    /// Callable from this node only: other nodes do not register it.
    Protected,
    /// Not registered at all, so not callable through the broker.
    Private,
}

impl Visibility {
    /// The Moleculer name, e.g. `protected`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Published => "published",
            Self::Public => "public",
            Self::Protected => "protected",
            Self::Private => "private",
        }
    }

    /// Reads a Moleculer name; anything else is `Published`.
    pub(crate) fn parse(name: Option<&str>) -> Self {
        match name {
            Some("public") => Self::Public,
            Some("protected") => Self::Protected,
            Some("private") => Self::Private,
            _ => Self::Published,
        }
    }
}

/// Event subscription as seen by middlewares.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EventDef {
    /// Subscribed event name or pattern.
    pub name: Arc<str>,
    /// Balancing group.
    pub group: Arc<str>,
    /// Full service name.
    pub service: Arc<str>,
    /// Payload schema in Moleculer's validator format, checked before the handler runs.
    pub params: Option<Value>,
    /// Bulkhead of this handler, replacing the broker's.
    pub bulkhead: Option<Bulkhead>,
    /// Tracing of this handler, replacing the broker's tags.
    pub tracing: Option<HandlerTracing>,
    /// Balancing strategy of this event, in place of the broker's.
    pub strategy: Option<Strategy>,
    /// `bulkhead` as declared, with only the fields that were set, published as it is; a
    /// remote event's, as its node published it.
    pub published: Map<String, Value>,
}

/// A local service as the service hooks of [`Middleware`] see it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServiceDef {
    /// Name without the version.
    pub name: Arc<str>,
    /// Name with the version prefix, e.g. `v2.math`.
    pub full_name: Arc<str>,
    /// Version, if set.
    pub version: Option<Version>,
    /// Settings, `$secureSettings` included.
    pub settings: Map<String, Value>,
    /// Metadata.
    pub metadata: Map<String, Value>,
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

    /// Wraps outgoing calls: `call`, `call_with` and [`Context::call`], as Moleculer's `call`
    /// hook. `call_stream` is not wrapped.
    fn call(&self, next: CallHandler) -> CallHandler {
        next
    }

    /// Wraps outgoing balanced events: `emit`, `emit_with` and [`Context::emit`].
    fn emit(&self, next: EmitHandler) -> EmitHandler {
        next
    }

    /// Wraps outgoing broadcasts: `broadcast`, `broadcast_with` and [`Context::broadcast`].
    fn broadcast(&self, next: EmitHandler) -> EmitHandler {
        next
    }

    /// Wraps local-only broadcasts: `broadcast_local` and internal `$` events.
    fn broadcast_local(&self, next: EmitHandler) -> EmitHandler {
        next
    }

    /// Runs once, right after the broker is built, as Moleculer's `created`.
    fn created(&self, _broker: &ServiceBroker) {}

    /// Runs when the broker starts, before the transporter connects and the services start,
    /// as Moleculer's `starting`.
    fn starting(&self, _broker: &ServiceBroker) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Runs once the broker has started, after its services.
    fn started(&self, _broker: &ServiceBroker) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Runs when the broker stops, before its services are unpublished, in reverse order of
    /// the middlewares.
    fn stopping(&self, _broker: &ServiceBroker) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Runs once the broker has stopped, in reverse order of the middlewares.
    fn stopped(&self, _broker: &ServiceBroker) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// A local service is being created, after its mixins are merged.
    fn service_creating(&self, _service: &ServiceDef) {}

    /// A local service was created.
    fn service_created(&self, _service: &ServiceDef) {}

    /// A local service starts, before it waits for its dependencies.
    fn service_starting(&self, _service: &ServiceDef) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// A local service started and was published.
    fn service_started(&self, _service: &ServiceDef) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// A local service is stopping, in reverse order of the middlewares.
    fn service_stopping(&self, _service: &ServiceDef) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// A local service stopped, in reverse order of the middlewares.
    fn service_stopped(&self, _service: &ServiceDef) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Marks the timeout middleware: the action fallback wraps right after it, as in
    /// Moleculer's middleware order.
    #[doc(hidden)]
    fn is_timeout(&self) -> bool {
        false
    }
}

/// Applies the call, action or broker timeout. The deadline also bounds nested calls.
pub(crate) struct Timeout(pub Option<Duration>);

impl Middleware for Timeout {
    fn is_timeout(&self) -> bool {
        true
    }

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
        let (name, service) = (action.name.clone(), action.service.clone());
        Arc::new(move |mut ctx: Context| {
            let Some(timeout) = ctx.timeout.or(fallback).filter(|t| !t.is_zero()) else {
                return next(ctx);
            };
            ctx.timeout = Some(timeout);
            if ctx.deadline.is_none() {
                ctx.deadline = Instant::now().checked_add(timeout);
            }
            let (name, node_id) = (name.clone(), ctx.node_id.clone());
            // Only with metrics on does the timeout path need the broker.
            let counted = ctx
                .broker
                .metrics()
                .is_some()
                .then(|| (ctx.broker.clone(), service.clone()));
            let fut = next(ctx);
            Box::pin(async move {
                tokio::time::timeout(timeout, fut)
                    .await
                    .unwrap_or_else(|_| {
                        tracing::warn!(action = %name, "request timed out");
                        if let Some((broker, service)) = &counted {
                            let labels = [("service", &**service), ("action", &*name)];
                            broker.count_fault(|f| &f.timeout, &labels);
                        }
                        Err(Error::request_timeout(&name, &node_id))
                    })
            })
        })
    }
}
