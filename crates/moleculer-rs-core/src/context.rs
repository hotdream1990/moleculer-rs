// Ported from moleculerjs/moleculer src/context.js

use std::{
    fmt,
    future::Future,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

use serde::de::DeserializeOwned;
use serde_json::{Map, Value};

use crate::{
    ActionDef, Error, FallbackHandler, Meta, Result, ServiceBroker, Span, SpanOptions, SpanService,
    dispatch::{
        McallDef, all_or_first_error, keyed, keyed_calls, keyed_settled, settle, spawn_calls,
        with_options,
    },
    stream::Stream,
};

/// How an event was sent.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventType {
    /// Balanced: one handler per group.
    Emit,
    /// Every handler on every node.
    Broadcast,
    /// Every handler on this node.
    BroadcastLocal,
}

/// Event details carried by an event context.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EventInfo {
    /// Emitted event name.
    pub name: Arc<str>,
    /// How it was sent.
    pub kind: EventType,
    /// Target groups; empty means all.
    pub groups: Vec<String>,
}

/// Options of [`ServiceBroker::call_with`].
///
/// The type is `#[non_exhaustive]`: build it with [`CallOptions::default`] and the setters, or
/// assign a public field on a value. A struct literal, or `..Default::default()`, does not
/// compile outside this crate.
///
/// ```
/// use std::time::Duration;
/// use moleculer_rs_core::CallOptions;
///
/// let opts = CallOptions::default()
///     .timeout(Duration::from_secs(2))
///     .retries(3)
///     .request_id("req-1");
/// assert_eq!(opts.retries, Some(3));
/// ```
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct CallOptions {
    /// Request timeout. Overrides the action and broker timeouts.
    pub timeout: Option<Duration>,
    /// Call this node instead of balancing.
    pub node_id: Option<String>,
    /// Meta merged over the parent meta.
    pub meta: Option<Map<String, Value>>,
    /// Stream sent with the request, read by the handler from [`Context::stream`]. A stream
    /// can be read only once, so a call with one is never retried; its fallback still applies.
    pub stream: Option<Stream>,
    /// Retries for this call. Needs a broker [`RetryPolicy`](crate::RetryPolicy).
    pub retries: Option<u32>,
    /// Response returned when the request fails: a value or a function of the context and
    /// the error. As in Moleculer, a falsy value (`null`, `false`, `0`, `""`) is no fallback.
    pub fallback: Option<Fallback>,
    /// Request headers, read by the handler with [`Context::headers`]. Not passed on to
    /// nested calls.
    pub headers: Option<Map<String, Value>>,
    /// Request ID of the call and its nested calls, e.g. a gateway's `X-Request-ID`.
    pub request_id: Option<Arc<str>>,
    /// Caller name shown to the handler as `ctx.caller`.
    pub caller: Option<Arc<str>>,
    /// Track this call for the graceful stop, over the broker's `tracking` setting.
    pub tracking: Option<bool>,
    /// Carries the reply stream through the middlewares' `call` hooks, which return a value.
    pub(crate) reply: Option<ReplySlot>,
}

/// Where the call behind the `call` hooks leaves the stream its action answered with.
pub(crate) type ReplySlot = Arc<Mutex<Option<Stream>>>;

impl CallOptions {
    /// Sets the request timeout. Default: none, the action or broker timeout applies.
    pub fn timeout(mut self, timeout: Duration) -> Self {
        self.timeout = Some(timeout);
        self
    }

    /// Sets the node to call instead of balancing. Default: none, the call is balanced.
    pub fn node_id(mut self, node_id: impl Into<String>) -> Self {
        self.node_id = Some(node_id.into());
        self
    }

    /// Sets the meta merged over the parent meta. Default: none.
    pub fn meta(mut self, meta: Map<String, Value>) -> Self {
        self.meta = Some(meta);
        self
    }

    /// Sets the stream sent with the request. Default: none.
    pub fn stream(mut self, stream: Stream) -> Self {
        self.stream = Some(stream);
        self
    }

    /// Sets the retries of this call, over the broker's. Default: none, the retry policy of the
    /// broker or action applies.
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = Some(retries);
        self
    }

    /// Sets the response returned when the request fails. Default: none, the error is returned.
    pub fn fallback(mut self, fallback: Fallback) -> Self {
        self.fallback = Some(fallback);
        self
    }

    /// Sets the request headers. Default: none.
    pub fn headers(mut self, headers: Map<String, Value>) -> Self {
        self.headers = Some(headers);
        self
    }

    /// Sets the request ID of the call and its nested calls. Default: none, one is generated.
    pub fn request_id(mut self, request_id: impl Into<Arc<str>>) -> Self {
        self.request_id = Some(request_id.into());
        self
    }

    /// Sets the caller name shown to the handler as `ctx.caller`. Default: none.
    pub fn caller(mut self, caller: impl Into<Arc<str>>) -> Self {
        self.caller = Some(caller.into());
        self
    }

    /// Turns tracking of this call for the graceful stop on or off. Default: none, the
    /// `tracking` setting of the broker applies.
    pub fn tracking(mut self, tracking: bool) -> Self {
        self.tracking = Some(tracking);
        self
    }
}

/// The `fallbackResponse` call option: what a failed call answers with.
#[derive(Clone)]
#[non_exhaustive]
pub enum Fallback {
    /// A fixed response.
    Value(Value),
    /// A response computed from the context of the failed request and its error.
    Handler(FallbackHandler),
}

impl Fallback {
    /// A fixed response.
    pub fn value(value: impl Into<Value>) -> Self {
        Self::Value(value.into())
    }

    /// A response computed from the context of the failed request and its error.
    pub fn handler<F, Fut, R>(handler: F) -> Self
    where
        F: Fn(Context, Error) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<R>> + Send + 'static,
        R: Into<Value>,
    {
        Self::Handler(Arc::new(move |ctx, err| {
            let fut = handler(ctx, err);
            Box::pin(async move { fut.await.map(Into::into) })
        }))
    }

    /// Moleculer's `if (ctx.options.fallbackResponse)`: only a truthy response is a fallback.
    pub(crate) fn applies(&self) -> bool {
        match self {
            Self::Handler(_) => true,
            Self::Value(Value::Null) => false,
            Self::Value(Value::Bool(truthy)) => *truthy,
            Self::Value(Value::Number(n)) => n.as_f64().is_some_and(|n| n != 0.0),
            Self::Value(Value::String(s)) => !s.is_empty(),
            Self::Value(_) => true,
        }
    }
}

impl From<Value> for Fallback {
    fn from(value: Value) -> Self {
        Self::Value(value)
    }
}

impl fmt::Debug for Fallback {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Value(value) => f.debug_tuple("Value").field(value).finish(),
            Self::Handler(_) => f.write_str("Handler(..)"),
        }
    }
}

/// A local service, as Moleculer's `ctx.service`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServiceInfo {
    /// Full name, e.g. `v2.math`.
    pub name: Arc<str>,
    /// Name without the version, e.g. `math`.
    pub raw_name: Arc<str>,
    /// Version: a number, a string or `null`.
    pub version: Value,
    /// Settings, without `$secureSettings` and the paths it lists.
    pub settings: Value,
    /// Metadata.
    pub metadata: Value,
}

/// Options of [`ServiceBroker::emit_with`] and [`ServiceBroker::broadcast_with`].
///
/// The type is `#[non_exhaustive]`: build it with [`EventOptions::default`] and the setters, or
/// assign a public field on a value. A struct literal, or `..Default::default()`, does not
/// compile outside this crate.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct EventOptions {
    /// Target groups; empty means all.
    pub groups: Vec<String>,
    /// Meta merged over the parent meta.
    pub meta: Option<Map<String, Value>>,
    /// Event headers, read by the handlers with [`Context::headers`].
    pub headers: Option<Map<String, Value>>,
    /// Return the first error of sending or of a local handler; by default they are only
    /// logged, as Moleculer's `throwError` option.
    pub throw_error: bool,
}

impl EventOptions {
    /// Sets the target groups. Default: none, all groups.
    pub fn groups<I, S>(mut self, groups: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.groups = groups.into_iter().map(Into::into).collect();
        self
    }

    /// Sets the meta merged over the parent meta. Default: none.
    pub fn meta(mut self, meta: Map<String, Value>) -> Self {
        self.meta = Some(meta);
        self
    }

    /// Sets the event headers. Default: none.
    pub fn headers(mut self, headers: Map<String, Value>) -> Self {
        self.headers = Some(headers);
        self
    }

    /// Returns the first error of sending or of a local handler instead of only logging it.
    /// Default: `false`.
    pub fn throw_error(mut self, throw_error: bool) -> Self {
        self.throw_error = throw_error;
        self
    }
}

/// State of one action call or event delivery.
#[derive(Clone)]
pub struct Context {
    /// Context ID.
    pub id: Arc<str>,
    /// Broker that created the context.
    pub broker: ServiceBroker,
    /// Target node for calls, sender node for events.
    pub node_id: Arc<str>,
    /// Called action name.
    pub action: Option<Arc<str>>,
    /// Event details.
    pub event: Option<EventInfo>,
    /// Full name of the handling service.
    pub service: Option<Arc<str>>,
    /// Action params or event payload.
    pub params: Value,
    /// Meta, copied into nested calls and merged back when they finish.
    pub meta: Meta,
    /// Depth in the call chain, starting at 1.
    pub level: u32,
    /// ID shared by the whole call chain.
    pub request_id: Arc<str>,
    /// ID of the parent context.
    pub parent_id: Option<Arc<str>>,
    /// Full name of the calling service.
    pub caller: Option<Arc<str>>,
    /// Whether the trace is sampled; `None` until decided.
    pub tracing: Option<bool>,
    /// Active span of this context.
    pub span: Option<Span>,
    /// Effective request timeout.
    pub timeout: Option<Duration>,
    /// Stream sent with the request.
    pub stream: Option<Stream>,
    pub(crate) deadline: Option<Instant>,
}

impl Context {
    pub(crate) fn create(
        broker: &ServiceBroker,
        params: Value,
        meta: Option<Map<String, Value>>,
        timeout: Option<Duration>,
        parent: Option<&Context>,
    ) -> Self {
        let id = broker.uid();
        // Meta is built once: the parent's, then the call's over it.
        let meta = match parent {
            Some(parent) => {
                let mut map = parent.meta.to_map();
                map.extend(meta.unwrap_or_default());
                map
            }
            None => meta.unwrap_or_default(),
        };
        let mut ctx = Self {
            id: id.clone(),
            broker: broker.clone(),
            node_id: broker.node_id_arc(),
            action: None,
            event: None,
            service: None,
            params,
            meta: Meta::from_map(meta),
            level: 1,
            request_id: id,
            parent_id: None,
            caller: None,
            tracing: None,
            span: None,
            timeout,
            stream: None,
            deadline: None,
        };
        if let Some(parent) = parent {
            ctx.level = parent.level.saturating_add(1);
            ctx.request_id = parent.request_id.clone();
            ctx.parent_id = Some(parent.active_span_id());
            ctx.tracing = parent.tracing;
            ctx.caller = parent.service.clone();
        }
        ctx
    }

    /// The `requestID` and `caller` call options.
    pub(crate) fn apply_ids(&mut self, request_id: &Option<Arc<str>>, caller: &Option<Arc<str>>) {
        if let Some(id) = request_id {
            self.request_id = id.clone();
        }
        if let Some(caller) = caller {
            self.caller = Some(caller.clone());
        }
    }

    /// The `tracking` call option: only `false` matters, it opts the call out of tracking.
    pub(crate) fn apply_tracking(&mut self, tracking: Option<bool>) {
        if let Some(tracking) = tracking {
            self.meta
                .set_local(crate::tracker::TRACKING_KEY.into(), tracking.into());
        }
    }

    /// The `retries` call option, kept for the `options` tag of the call's span.
    pub(crate) fn apply_retries(&mut self, retries: Option<u32>) {
        if let Some(retries) = retries {
            self.meta
                .set_local(crate::tracer::RETRIES_KEY.into(), retries.into());
        }
    }

    /// Answers the request with a stream instead of the handler's return value.
    pub fn reply_stream(&self, stream: Stream) {
        self.meta.set_reply(stream);
    }

    /// Headers of this request or event (`ctx.headers`). Unlike meta, nested calls do not
    /// inherit them.
    pub fn headers(&self) -> Map<String, Value> {
        self.meta.headers()
    }

    /// One header of this request or event.
    pub fn header(&self, key: &str) -> Option<Value> {
        self.meta.header(key)
    }

    /// A value an earlier hook stored for this context (`ctx.locals`).
    pub fn local(&self, key: &str) -> Option<Value> {
        self.meta.local(key)
    }

    /// Stores a value for the later hooks and the handler of this context (`ctx.locals`).
    /// Locals are never sent to other nodes.
    pub fn set_local(&self, key: impl Into<String>, value: impl Into<Value>) {
        self.meta.set_local(key.into(), value.into());
    }

    /// Sets a header of the response (`ctx.responseHeaders`), sent back with a remote answer.
    pub fn set_response_header(&self, key: impl Into<String>, value: impl Into<Value>) {
        self.meta.set_response_header(key.into(), value.into());
    }

    /// Response headers set so far.
    pub fn response_headers(&self) -> Map<String, Value> {
        self.meta.response_headers()
    }

    /// Deserializes the params into `T`. Fails with a `ValidationError`.
    pub fn params_as<T: DeserializeOwned>(&self) -> Result<T> {
        T::deserialize(&self.params).map_err(|err| Error::validation(err.to_string(), None))
    }

    /// Definition of the called action: params schema, cache settings, custom properties...
    /// (`ctx.action`). Looks it up in the registry, so call it once and keep the result.
    pub fn action_def(&self) -> Option<ActionDef> {
        self.broker
            .with_action(self.action.as_deref()?, ActionDef::clone)
    }

    /// The called action's name without the service prefix (`ctx.action.rawName`).
    pub fn action_raw_name(&self) -> Option<&str> {
        let action = self.action.as_deref()?;
        let raw = self
            .service
            .as_deref()
            .and_then(|service| action.strip_prefix(service)?.strip_prefix('.'));
        Some(raw.unwrap_or(action))
    }

    /// The local service handling this context (`ctx.service`) with its settings. Looks it up,
    /// so call it once and keep the result. `None` for a context of a remote service.
    pub fn service_info(&self) -> Option<ServiceInfo> {
        let name = self.service.as_deref()?;
        let services = self.broker.local_services();
        let entry = &services.iter().find(|s| &*s.entry.name == name)?.entry;
        Some(ServiceInfo {
            name: entry.name.clone(),
            raw_name: entry.raw_name.clone(),
            version: entry.version.clone(),
            settings: entry.settings.clone(),
            metadata: entry.metadata.clone(),
        })
    }

    fn active_span_id(&self) -> Arc<str> {
        self.span.as_ref().map_or_else(|| self.id.clone(), Span::id)
    }

    /// Starts a custom span under the active span of this context. Finish it with
    /// [`Span::finish`]. Does nothing when the broker has no tracing.
    pub fn start_span(&self, name: impl Into<String>) -> Span {
        if let Some(parent) = &self.span {
            return parent.start_span(name);
        }
        let Some(tracer) = self.broker.tracer() else {
            return Span::disabled();
        };
        let opts = SpanOptions {
            trace_id: Some(self.request_id.clone()),
            parent_id: self.parent_id.clone(),
            service: self.service.as_deref().map(SpanService::from_full_name),
            sampled: self.tracing,
            ..SpanOptions::default()
        };
        tracer.start_span(name, opts)
    }

    /// Copy of this context whose nested calls and events become children of `span`.
    pub fn with_span(&self, span: &Span) -> Self {
        Self {
            span: Some(span.clone()),
            ..self.clone()
        }
    }

    /// Calls an action as a child of this context.
    pub async fn call(&self, action: &str, params: impl Into<Value>) -> Result<Value> {
        self.call_with(action, params, CallOptions::default()).await
    }

    /// Calls an action with options as a child of this context.
    pub async fn call_with(
        &self,
        action: &str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> Result<Value> {
        let opts = self.child_options(action, opts)?;
        self.broker
            .call_inner(action, params.into(), opts, Some(self), true)
            .await
    }

    /// Calls an action as a child of this context; also returns the stream it answered with
    /// ([`Context::reply_stream`]), if any.
    pub async fn call_with_stream(
        &self,
        action: &str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> Result<(Value, Option<Stream>)> {
        let mut opts = self.child_options(action, opts)?;
        if self.broker.0.outgoing.call.is_some() {
            opts.reply = Some(ReplySlot::default());
        }
        self.broker
            .call_full(action, params.into(), opts, Some(self), true)
            .await
    }

    /// The distributed timeout and the `maxCallLevel` check of a nested call.
    fn child_options(&self, action: &str, mut opts: CallOptions) -> Result<CallOptions> {
        if let Some(deadline) = self.deadline {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Error::request_skipped(action, self.broker.node_id()));
            }
            // A zero timeout means none, so the time left still bounds the call, as in Moleculer.
            opts.timeout = Some(match opts.timeout {
                Some(t) if !t.is_zero() => t.min(left),
                _ => left,
            });
        }
        let max = self.broker.options().max_call_level;
        if max > 0 && self.level >= max {
            return Err(Error::max_call_level(self.broker.node_id(), self.level));
        }
        Ok(opts)
    }

    /// Emits a balanced event as a child of this context.
    pub async fn emit(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        let opts = EventOptions::default();
        self.broker
            .event_inner(event, data.into(), opts, EventType::Emit, Some(self), true)
            .await
    }

    /// Emits a balanced event with groups, meta or headers, as a child of this context.
    pub async fn emit_with(
        &self,
        event: &str,
        data: impl Into<Value>,
        opts: EventOptions,
    ) -> Result<()> {
        let kind = EventType::Emit;
        self.broker
            .event_inner(event, data.into(), opts, kind, Some(self), true)
            .await
    }

    /// Broadcasts an event with groups, meta or headers, as a child of this context.
    pub async fn broadcast_with(
        &self,
        event: &str,
        data: impl Into<Value>,
        opts: EventOptions,
    ) -> Result<()> {
        let kind = EventType::Broadcast;
        self.broker
            .event_inner(event, data.into(), opts, kind, Some(self), true)
            .await
    }

    /// Calls several actions at once as children of this context; fails with the first
    /// error, like Moleculer's `ctx.mcall`.
    pub async fn mcall<I, S>(&self, calls: I) -> Result<Vec<Value>>
    where
        I: IntoIterator<Item = (S, Value)>,
        S: AsRef<str>,
    {
        let calls = calls
            .into_iter()
            .map(|(a, p)| (a, p, CallOptions::default()));
        self.mcall_with(calls).await
    }

    /// [`mcall`](Self::mcall) with options for each call.
    pub async fn mcall_with<I, S>(&self, calls: I) -> Result<Vec<Value>>
    where
        I: IntoIterator<Item = (S, Value, CallOptions)>,
        S: AsRef<str>,
    {
        all_or_first_error(spawn_calls(self, with_options(calls))).await
    }

    /// Calls several actions at once as children of this context and returns every outcome
    /// (`ctx.mcall` with `settled`).
    pub async fn mcall_settled<I, S>(&self, calls: I) -> Vec<Result<Value>>
    where
        I: IntoIterator<Item = (S, Value)>,
        S: AsRef<str>,
    {
        let calls = calls
            .into_iter()
            .map(|(a, p)| (a, p, CallOptions::default()));
        self.mcall_settled_with(calls).await
    }

    /// [`mcall_settled`](Self::mcall_settled) with options for each call.
    pub async fn mcall_settled_with<I, S>(&self, calls: I) -> Vec<Result<Value>>
    where
        I: IntoIterator<Item = (S, Value, CallOptions)>,
        S: AsRef<str>,
    {
        settle(self, with_options(calls)).await
    }

    /// The keyed form of `ctx.mcall` (`{ key: { action, params, options } }`): the results by
    /// key, or the first error. A call without options uses `common`.
    pub async fn mcall_keyed<I, K, D>(
        &self,
        calls: I,
        common: CallOptions,
    ) -> Result<Map<String, Value>>
    where
        I: IntoIterator<Item = (K, D)>,
        K: Into<String>,
        D: Into<McallDef>,
    {
        let (keys, calls) = keyed_calls(calls, &common);
        keyed(self, keys, calls).await
    }

    /// [`mcall_keyed`](Self::mcall_keyed) with `settled`: only the results of the calls that
    /// succeeded, as in Moleculer.
    pub async fn mcall_keyed_settled<I, K, D>(
        &self,
        calls: I,
        common: CallOptions,
    ) -> Map<String, Value>
    where
        I: IntoIterator<Item = (K, D)>,
        K: Into<String>,
        D: Into<McallDef>,
    {
        let (keys, calls) = keyed_calls(calls, &common);
        keyed_settled(self, keys, calls).await
    }

    /// Broadcasts an event as a child of this context.
    pub async fn broadcast(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        let opts = EventOptions::default();
        self.broker
            .event_inner(
                event,
                data.into(),
                opts,
                EventType::Broadcast,
                Some(self),
                true,
            )
            .await
    }
}

pub(crate) fn uid() -> Arc<str> {
    let bytes = fastrand::u128(..).to_le_bytes();
    let id = uuid::Builder::from_random_bytes(bytes).into_uuid();
    let mut buf = uuid::Uuid::encode_buffer();
    Arc::from(&*id.hyphenated().encode_lower(&mut buf))
}

impl ServiceBroker {
    /// A new context, event or ping ID: from the `uid_generator`, or a random UUID.
    pub(crate) fn uid(&self) -> Arc<str> {
        match &self.0.uid_generator {
            Some(generate) => generate().into(),
            None => uid(),
        }
    }
}
