// Ported from moleculerjs/moleculer src/service.js (action and event definitions)

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use serde_json::{Map, Value};

use crate::{
    Bulkhead, CacheOptions, CircuitBreaker, Context, Error, HandlerTracing, Result, RetryPolicy,
    Visibility,
    hooks::Hooks,
    service::{defaults_deep, defaults_deep_value},
};

/// Boxed `Send` future.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
/// Type-erased action handler.
pub type ActionHandler = Arc<dyn Fn(Context) -> BoxFuture<Result<Value>> + Send + Sync>;
/// Type-erased event handler.
pub type EventHandler = Arc<dyn Fn(Context) -> BoxFuture<Result<()>> + Send + Sync>;
/// Type-erased action fallback, called with the context and the error.
pub type FallbackHandler = Arc<dyn Fn(Context, Error) -> BoxFuture<Result<Value>> + Send + Sync>;

/// An action: a named request handler.
pub struct Action {
    pub(crate) name: String,
    pub(crate) handler: ActionHandler,
    pub(crate) timeout: Option<Duration>,
    pub(crate) fallback: Option<FallbackHandler>,
    pub(crate) cache: Option<CacheOptions>,
    pub(crate) params: Option<Value>,
    pub(crate) visibility: Option<Visibility>,
    pub(crate) hooks: Hooks,
    pub(crate) bulkhead: Option<Bulkhead>,
    pub(crate) retry_policy: Option<RetryPolicy>,
    pub(crate) circuit_breaker: Option<CircuitBreaker>,
    pub(crate) tracing: Option<HandlerTracing>,
    pub(crate) rest: Option<Value>,
    pub(crate) props: Map<String, Value>,
}

impl Action {
    /// Creates an action. The handler may return anything convertible into a JSON [`Value`].
    pub fn new<F, Fut, R>(name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        let handler: ActionHandler = Arc::new(move |ctx| {
            let fut = handler(ctx);
            Box::pin(async move { fut.await.map(Into::into) })
        });
        Self {
            name: name.into(),
            handler,
            timeout: None,
            fallback: None,
            cache: None,
            params: None,
            visibility: None,
            hooks: Hooks::default(),
            bulkhead: None,
            retry_policy: None,
            circuit_breaker: None,
            tracing: None,
            rest: None,
            props: Map::new(),
        }
    }

    /// Fills what this action leaves unset from the same action of a mixin, as `defaultsDeep`
    /// does in Moleculer. Hooks of both run, the mixin's `before` first. The handler stays.
    pub(crate) fn inherit(&mut self, mixin: Action) {
        self.timeout = self.timeout.or(mixin.timeout);
        self.fallback = self.fallback.take().or(mixin.fallback);
        self.cache = match (self.cache.take(), mixin.cache) {
            (Some(own), Some(base)) => Some(CacheOptions {
                enabled: own.enabled,
                keys: own.keys.or(base.keys),
                ttl: own.ttl.or(base.ttl),
                lock: own.lock.or(base.lock),
                keygen: own.keygen.or(base.keygen),
            }),
            (own, base) => own.or(base),
        };
        self.params = merge_json(self.params.take(), mixin.params);
        self.rest = merge_json(self.rest.take(), mixin.rest);
        self.visibility = self.visibility.or(mixin.visibility);
        self.hooks.merge(mixin.hooks);
        self.bulkhead = self.bulkhead.take().or(mixin.bulkhead);
        self.retry_policy = self.retry_policy.take().or(mixin.retry_policy);
        self.circuit_breaker = self.circuit_breaker.take().or(mixin.circuit_breaker);
        self.tracing = self.tracing.take().or(mixin.tracing);
        let mut base = mixin.props;
        defaults_deep(&mut self.props, &mut base);
    }

    /// Sets a custom property of the action schema (e.g. `openapi`, `auth`, or moleculer-web's
    /// `responseType`), published to other nodes as Moleculer publishes extra action keys.
    pub fn prop(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.props.insert(key.into(), value.into());
        self
    }

    /// Sets who may call the action; see [`Visibility`].
    pub fn visibility(mut self, visibility: Visibility) -> Self {
        self.visibility = Some(visibility);
        self
    }

    /// Overrides the broker request timeout for this action.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Caches results. Needs a broker cacher, see [`BrokerBuilder::cacher`](crate::BrokerBuilder::cacher).
    pub fn cache(mut self, cache: CacheOptions) -> Self {
        self.cache = Some(cache);
        self
    }

    /// Params schema in Moleculer's validator format, e.g. `{"a": "number"}`. Published to
    /// other nodes and checked before the handler runs.
    pub fn params(mut self, schema: Value) -> Self {
        self.params = Some(schema);
        self
    }

    /// Limits concurrent runs of this action, in place of the broker's bulkhead. Set
    /// `enabled: false` to turn the broker's off here.
    pub fn bulkhead(mut self, bulkhead: Bulkhead) -> Self {
        self.bulkhead = Some(bulkhead);
        self
    }

    /// Retries failed calls of this action, in place of the broker's policy. Published, so
    /// callers on other nodes, Moleculer ones included, retry with it.
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.retry_policy = Some(policy);
        self
    }

    /// Circuit breaker of this action, in place of the broker's. Published, so callers on
    /// other nodes, Moleculer ones included, use it.
    pub fn circuit_breaker(mut self, breaker: CircuitBreaker) -> Self {
        self.circuit_breaker = Some(breaker);
        self
    }

    /// Span of this action: [`HandlerTracing::Off`] for none, or other tags than the broker's.
    pub fn tracing(mut self, tracing: HandlerTracing) -> Self {
        self.tracing = Some(tracing);
        self
    }

    /// The action's `rest` property, e.g. `"GET /users/:id"`, a list of them or an object, as
    /// in Moleculer. Published, so API gateways with `autoAliases` (moleculer-web's too) route
    /// to it.
    pub fn rest(mut self, rest: impl Into<Value>) -> Self {
        self.rest = Some(rest.into());
        self
    }

    /// Answers in place of the action when a call to it fails, after any retries.
    pub fn fallback<F, Fut, R>(mut self, fallback: F) -> Self
    where
        F: Fn(Context, Error) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        self.fallback = Some(Arc::new(move |ctx, err| {
            let fut = fallback(ctx, err);
            Box::pin(async move { fut.await.map(Into::into) })
        }));
        self
    }

    /// Runs before the handler; may change the context, e.g. its params.
    pub fn before<F, Fut>(mut self, hook: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Context>> + Send + 'static,
    {
        self.hooks.add_before("", hook);
        self
    }

    /// Runs after the handler succeeds; may change the response.
    pub fn after<F, Fut, R>(mut self, hook: F) -> Self
    where
        F: Fn(Context, Value) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        self.hooks.add_after("", hook);
        self
    }

    /// Runs when the handler or a hook fails; may answer instead.
    pub fn error<F, Fut, R>(mut self, hook: F) -> Self
    where
        F: Fn(Context, Error) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        self.hooks.add_error("", hook);
        self
    }
}

fn merge_json(own: Option<Value>, base: Option<Value>) -> Option<Value> {
    match (own, base) {
        (Some(mut own), Some(base)) => {
            defaults_deep_value(&mut own, base);
            Some(own)
        }
        (own, base) => own.or(base),
    }
}

/// An event subscription.
pub struct Event {
    pub(crate) name: String,
    pub(crate) group: Option<String>,
    pub(crate) handler: EventHandler,
    pub(crate) debounce: Option<Duration>,
    pub(crate) throttle: Option<Duration>,
    pub(crate) params: Option<Value>,
    pub(crate) bulkhead: Option<Bulkhead>,
    pub(crate) tracing: Option<HandlerTracing>,
}

impl Event {
    /// Fills what this event leaves unset from the same event of a mixin; both handlers run.
    pub(crate) fn inherit(&mut self, mixin: Event) {
        self.handler = crate::service::both(mixin.handler, self.handler.clone());
        self.group = self.group.take().or(mixin.group);
        self.debounce = self.debounce.or(mixin.debounce);
        self.throttle = self.throttle.or(mixin.throttle);
        self.params = merge_json(self.params.take(), mixin.params);
        self.bulkhead = self.bulkhead.take().or(mixin.bulkhead);
        self.tracing = self.tracing.take().or(mixin.tracing);
    }

    /// Subscribes to an event name. Supports `*` (one segment), `**` (any) and `?` wildcards.
    pub fn new<F, Fut>(name: impl Into<String>, handler: F) -> Self
    where
        F: Fn(Context) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let handler: EventHandler = Arc::new(move |ctx| Box::pin(handler(ctx)));
        Self {
            name: name.into(),
            group: None,
            handler,
            debounce: None,
            throttle: None,
            params: None,
            bulkhead: None,
            tracing: None,
        }
    }

    /// Payload schema in Moleculer's validator format, e.g. `{"id": "number"}`. Published to
    /// other nodes and checked before the handler runs.
    pub fn params(mut self, schema: Value) -> Self {
        self.params = Some(schema);
        self
    }

    /// Limits concurrent runs of this handler, in place of the broker's bulkhead. Set
    /// `enabled: false` to turn the broker's off here.
    pub fn bulkhead(mut self, bulkhead: Bulkhead) -> Self {
        self.bulkhead = Some(bulkhead);
        self
    }

    /// Span of this handler: [`HandlerTracing::Off`] for none, or other tags than the broker's.
    pub fn tracing(mut self, tracing: HandlerTracing) -> Self {
        self.tracing = Some(tracing);
        self
    }

    /// Sets the balancing group. Defaults to the service name.
    pub fn group(mut self, group: impl Into<String>) -> Self {
        self.group = Some(group.into());
        self
    }

    /// Handles only the last event of a burst, once `wait` passes without another one.
    pub fn debounce(mut self, wait: Duration) -> Self {
        self.debounce = Some(wait).filter(|w| !w.is_zero());
        self
    }

    /// Handles at most one event per `wait`; the others are dropped.
    pub fn throttle(mut self, wait: Duration) -> Self {
        self.throttle = Some(wait).filter(|w| !w.is_zero());
        self
    }
}
