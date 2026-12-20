// Ported from moleculerjs/moleculer src/service.js (action and event definitions)

use std::{future::Future, pin::Pin, sync::Arc, time::Duration};

use serde_json::{Map, Value};

use crate::{
    BrokerOptions, Bulkhead, CacheOptions, CircuitBreaker, Context, Error, HandlerTracing, Result,
    RetryPolicy, Strategy, Visibility,
    hooks::Hooks,
    service::{defaults_deep, defaults_deep_value},
};

/// What `#[action]` wraps the value a handler returns in: a `Value` goes out as it is, any other
/// type is turned into one. `Reply(v).into_value()` picks the first by method priority (an
/// inherent method beats a trait method), so a handler returning `Value` does not pay for
/// serialising the whole tree into a second one.
#[doc(hidden)]
pub struct Reply<T>(pub T);

impl Reply<Value> {
    pub fn into_value(self) -> Result<Value> {
        Ok(self.0)
    }
}

#[doc(hidden)]
pub trait ReplyValue {
    fn into_value(self) -> Result<Value>;
}

impl<T: serde::Serialize> ReplyValue for Reply<T> {
    fn into_value(self) -> Result<Value> {
        serde_json::to_value(self.0).map_err(Error::from)
    }
}

/// Boxed `Send` future.
pub type BoxFuture<T> = Pin<Box<dyn Future<Output = T> + Send>>;
/// Type-erased action handler.
pub type ActionHandler = Arc<dyn Fn(Context) -> BoxFuture<Result<Value>> + Send + Sync>;
/// Type-erased event handler.
pub type EventHandler = Arc<dyn Fn(Context) -> BoxFuture<Result<()>> + Send + Sync>;
/// Type-erased action fallback, called with the context and the error.
pub type FallbackHandler = Arc<dyn Fn(Context, Error) -> BoxFuture<Result<Value>> + Send + Sync>;

/// Retry settings of one action. Fields left `None` come from the broker's policy, as
/// Moleculer merges an action's `retryPolicy` over the broker's: `retries` alone does not turn
/// retries on, set [`enabled`](Self::enabled) too. A [`RetryPolicy`] converts into one with
/// every field set.
///
/// `#[non_exhaustive]`: build it with [`RetryOptions::new`] and the setters, or assign a public
/// field on a value. A struct literal does not compile outside this crate.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct RetryOptions {
    /// Turns retries on or off for this action.
    pub enabled: Option<bool>,
    /// Retries after the first attempt.
    pub retries: Option<u32>,
    /// Delay before the first retry.
    pub delay: Option<Duration>,
    /// Upper bound of the delay.
    pub max_delay: Option<Duration>,
    /// Delay multiplier between retries.
    pub factor: Option<f64>,
    /// Which errors to retry.
    pub check: Option<fn(&Error) -> bool>,
}

impl RetryOptions {
    /// Options that change nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Turns retries on or off.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }

    /// Sets the retries after the first attempt.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = Some(retries);
        self
    }

    /// Sets the delay before the first retry.
    pub fn delay(mut self, delay: Duration) -> Self {
        self.delay = Some(delay);
        self
    }

    /// Sets the upper bound of the delay.
    pub fn max_delay(mut self, max_delay: Duration) -> Self {
        self.max_delay = Some(max_delay);
        self
    }

    /// Sets the delay multiplier between retries.
    pub fn factor(mut self, factor: f64) -> Self {
        self.factor = Some(factor);
        self
    }

    /// Sets which errors to retry.
    pub fn check(mut self, check: fn(&Error) -> bool) -> Self {
        self.check = Some(check);
        self
    }

    /// Fields this one leaves unset, taken from `base`.
    fn or(self, base: Self) -> Self {
        Self {
            enabled: self.enabled.or(base.enabled),
            retries: self.retries.or(base.retries),
            delay: self.delay.or(base.delay),
            max_delay: self.max_delay.or(base.max_delay),
            factor: self.factor.or(base.factor),
            check: self.check.or(base.check),
        }
    }

    /// Merged over the broker's policy, which is off with its defaults when not set.
    pub(crate) fn merged(self, broker: &BrokerOptions) -> RetryPolicy {
        let base = broker.retry_policy.unwrap_or(RetryPolicy {
            enabled: false,
            ..RetryPolicy::default()
        });
        RetryPolicy {
            enabled: self.enabled.unwrap_or(base.enabled),
            retries: self.retries.unwrap_or(base.retries),
            delay: self.delay.unwrap_or(base.delay),
            max_delay: self.max_delay.unwrap_or(base.max_delay),
            factor: self.factor.unwrap_or(base.factor),
            check: self.check.unwrap_or(base.check),
        }
    }
}

impl From<RetryPolicy> for RetryOptions {
    fn from(p: RetryPolicy) -> Self {
        Self {
            enabled: Some(p.enabled),
            retries: Some(p.retries),
            delay: Some(p.delay),
            max_delay: Some(p.max_delay),
            factor: Some(p.factor),
            check: Some(p.check),
        }
    }
}

/// Circuit breaker settings of one action; fields left `None` come from the broker's, as for
/// [`RetryOptions`].
///
/// `#[non_exhaustive]`: build it with [`CircuitBreakerOptions::new`] and the setters, or assign
/// a public field on a value. A struct literal does not compile outside this crate.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct CircuitBreakerOptions {
    /// Turns the breaker on or off for this action.
    pub enabled: Option<bool>,
    /// Failure rate that trips the circuit, from 0 to 1.
    pub threshold: Option<f64>,
    /// Failures are counted over windows of this length.
    pub window_time: Option<Duration>,
    /// Calls needed in a window before the circuit can trip.
    pub min_request_count: Option<u32>,
    /// How long a tripped circuit stays open before the probe call.
    pub half_open_time: Option<Duration>,
    /// Which errors count as failures.
    pub check: Option<fn(&Error) -> bool>,
}

impl CircuitBreakerOptions {
    /// Options that change nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Turns the breaker on or off.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }

    /// Sets the failure rate that trips the circuit.
    pub fn threshold(mut self, threshold: f64) -> Self {
        self.threshold = Some(threshold);
        self
    }

    /// Sets the length of the failure counting windows.
    pub fn window_time(mut self, window_time: Duration) -> Self {
        self.window_time = Some(window_time);
        self
    }

    /// Sets the calls needed in a window before the circuit can trip.
    pub fn min_request_count(mut self, count: u32) -> Self {
        self.min_request_count = Some(count);
        self
    }

    /// Sets how long a tripped circuit stays open.
    pub fn half_open_time(mut self, half_open_time: Duration) -> Self {
        self.half_open_time = Some(half_open_time);
        self
    }

    /// Sets which errors count as failures.
    pub fn check(mut self, check: fn(&Error) -> bool) -> Self {
        self.check = Some(check);
        self
    }

    fn or(self, base: Self) -> Self {
        Self {
            enabled: self.enabled.or(base.enabled),
            threshold: self.threshold.or(base.threshold),
            window_time: self.window_time.or(base.window_time),
            min_request_count: self.min_request_count.or(base.min_request_count),
            half_open_time: self.half_open_time.or(base.half_open_time),
            check: self.check.or(base.check),
        }
    }

    pub(crate) fn merged(self, broker: &BrokerOptions) -> CircuitBreaker {
        let base = broker.circuit_breaker.unwrap_or(CircuitBreaker {
            enabled: false,
            ..CircuitBreaker::default()
        });
        CircuitBreaker {
            enabled: self.enabled.unwrap_or(base.enabled),
            threshold: self.threshold.unwrap_or(base.threshold),
            window_time: self.window_time.unwrap_or(base.window_time),
            min_request_count: self.min_request_count.unwrap_or(base.min_request_count),
            half_open_time: self.half_open_time.unwrap_or(base.half_open_time),
            check: self.check.unwrap_or(base.check),
        }
    }
}

impl From<CircuitBreaker> for CircuitBreakerOptions {
    fn from(b: CircuitBreaker) -> Self {
        Self {
            enabled: Some(b.enabled),
            threshold: Some(b.threshold),
            window_time: Some(b.window_time),
            min_request_count: Some(b.min_request_count),
            half_open_time: Some(b.half_open_time),
            check: Some(b.check),
        }
    }
}

/// Bulkhead settings of one action or event; fields left `None` come from the broker's, as
/// for [`RetryOptions`].
///
/// `#[non_exhaustive]`: build it with [`BulkheadOptions::new`] and the setters, or assign a
/// public field on a value. A struct literal does not compile outside this crate.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct BulkheadOptions {
    /// Turns the bulkhead on or off for this handler.
    pub enabled: Option<bool>,
    /// Runs at once.
    pub concurrency: Option<usize>,
    /// Waiting calls; more fail with `QueueIsFullError`. `0` means no limit.
    pub max_queue_size: Option<usize>,
}

impl BulkheadOptions {
    /// Options that change nothing.
    pub fn new() -> Self {
        Self::default()
    }

    /// Turns the bulkhead on or off.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = Some(enabled);
        self
    }

    /// Sets the runs at once.
    pub fn concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = Some(concurrency);
        self
    }

    /// Sets the waiting calls allowed.
    pub fn max_queue_size(mut self, size: usize) -> Self {
        self.max_queue_size = Some(size);
        self
    }

    fn or(self, base: Self) -> Self {
        Self {
            enabled: self.enabled.or(base.enabled),
            concurrency: self.concurrency.or(base.concurrency),
            max_queue_size: self.max_queue_size.or(base.max_queue_size),
        }
    }

    pub(crate) fn merged(self, broker: &BrokerOptions) -> Bulkhead {
        let base = broker.bulkhead.unwrap_or(Bulkhead {
            enabled: false,
            ..Bulkhead::default()
        });
        Bulkhead {
            enabled: self.enabled.unwrap_or(base.enabled),
            concurrency: self.concurrency.unwrap_or(base.concurrency),
            max_queue_size: self.max_queue_size.unwrap_or(base.max_queue_size),
        }
    }
}

impl From<Bulkhead> for BulkheadOptions {
    fn from(b: Bulkhead) -> Self {
        Self {
            enabled: Some(b.enabled),
            concurrency: Some(b.concurrency),
            max_queue_size: Some(b.max_queue_size),
        }
    }
}

/// `own` over `base`, field by field.
fn layer<T>(own: Option<T>, base: Option<T>, or: fn(T, T) -> T) -> Option<T> {
    match (own, base) {
        (Some(own), Some(base)) => Some(or(own, base)),
        (own, base) => own.or(base),
    }
}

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
    pub(crate) bulkhead: Option<BulkheadOptions>,
    pub(crate) retry_policy: Option<RetryOptions>,
    pub(crate) circuit_breaker: Option<CircuitBreakerOptions>,
    pub(crate) tracing: Option<HandlerTracing>,
    pub(crate) rest: Option<Value>,
    pub(crate) props: Map<String, Value>,
    pub(crate) strategy: Option<Strategy>,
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
            strategy: None,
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
                enabled_if: own.enabled_if.or(base.enabled_if),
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
        self.bulkhead = layer(self.bulkhead.take(), mixin.bulkhead, BulkheadOptions::or);
        self.retry_policy = layer(
            self.retry_policy.take(),
            mixin.retry_policy,
            RetryOptions::or,
        );
        self.circuit_breaker = layer(
            self.circuit_breaker.take(),
            mixin.circuit_breaker,
            CircuitBreakerOptions::or,
        );
        self.tracing = self.tracing.take().or(mixin.tracing);
        self.strategy = self.strategy.take().or(mixin.strategy);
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

    /// Limits concurrent runs of this action. Settings left unset come from the broker's
    /// bulkhead, which is off unless set, so give [`BulkheadOptions::enabled`] or a whole
    /// [`Bulkhead`].
    pub fn bulkhead(mut self, bulkhead: impl Into<BulkheadOptions>) -> Self {
        self.bulkhead = Some(bulkhead.into());
        self
    }

    /// Retries failed calls of this action. Settings left unset come from the broker's
    /// policy, which is off unless set, so give [`RetryOptions::enabled`] or a whole
    /// [`RetryPolicy`]. Published, so callers on other nodes, Moleculer ones included, retry
    /// with it.
    pub fn retry_policy(mut self, policy: impl Into<RetryOptions>) -> Self {
        self.retry_policy = Some(policy.into());
        self
    }

    /// Circuit breaker of this action. Settings left unset come from the broker's, which is
    /// off unless set, so give [`CircuitBreakerOptions::enabled`] or a whole
    /// [`CircuitBreaker`]. Published, so callers on other nodes, Moleculer ones included, use
    /// it.
    pub fn circuit_breaker(mut self, breaker: impl Into<CircuitBreakerOptions>) -> Self {
        self.circuit_breaker = Some(breaker.into());
        self
    }

    /// Balances calls of this action with this strategy, in place of the broker's, as
    /// `strategy` and `strategyOptions` do in Moleculer. Published to other nodes.
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = Some(strategy);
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
    pub(crate) bulkhead: Option<BulkheadOptions>,
    pub(crate) tracing: Option<HandlerTracing>,
    pub(crate) strategy: Option<Strategy>,
}

impl Event {
    /// Fills what this event leaves unset from the same event of a mixin; both handlers run.
    pub(crate) fn inherit(&mut self, mixin: Event) {
        self.handler = crate::service::both(mixin.handler, self.handler.clone());
        self.group = self.group.take().or(mixin.group);
        self.debounce = self.debounce.or(mixin.debounce);
        self.throttle = self.throttle.or(mixin.throttle);
        self.params = merge_json(self.params.take(), mixin.params);
        self.bulkhead = layer(self.bulkhead.take(), mixin.bulkhead, BulkheadOptions::or);
        self.tracing = self.tracing.take().or(mixin.tracing);
        self.strategy = self.strategy.take().or(mixin.strategy);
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
            strategy: None,
        }
    }

    /// Payload schema in Moleculer's validator format, e.g. `{"id": "number"}`. Published to
    /// other nodes and checked before the handler runs.
    pub fn params(mut self, schema: Value) -> Self {
        self.params = Some(schema);
        self
    }

    /// Limits concurrent runs of this handler. Settings left unset come from the broker's
    /// bulkhead, as for [`Action::bulkhead`].
    pub fn bulkhead(mut self, bulkhead: impl Into<BulkheadOptions>) -> Self {
        self.bulkhead = Some(bulkhead.into());
        self
    }

    /// Balances this event between the nodes of its group with this strategy, in place of
    /// the broker's. Published to other nodes.
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.strategy = Some(strategy);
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
