// Ported from moleculerjs/moleculer src/service-broker.js (call, emit, broadcast)

use std::{
    any::Any,
    future::Future,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    sync::Arc,
    task::{Context as TaskContext, Poll},
};

use futures_util::future::{join_all, try_join_all};
use serde_json::{Map, Value};
use tokio::task::JoinHandle;

use crate::{
    BoxFuture, CallOptions, Context, Error, EventHandler, EventInfo, EventOptions, EventRequest,
    EventType, Result, ServiceBroker, registry::EventEndpoint,
};

/// One call of an `mcall`: the action, its params and the options of this call. Without
/// options, the common options of the `mcall` apply, as Moleculer's `item.options || options`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct McallDef {
    /// Action name.
    pub action: String,
    /// Action params.
    pub params: Value,
    /// Options of this call, replacing the common ones.
    pub options: Option<CallOptions>,
}

impl McallDef {
    /// A call without options of its own.
    pub fn new(action: impl Into<String>, params: impl Into<Value>) -> Self {
        Self {
            action: action.into(),
            params: params.into(),
            options: None,
        }
    }

    /// Sets the options of this call.
    pub fn options(mut self, options: CallOptions) -> Self {
        self.options = Some(options);
        self
    }
}

impl<S: AsRef<str>> From<(S, Value)> for McallDef {
    fn from((action, params): (S, Value)) -> Self {
        Self::new(action.as_ref(), params)
    }
}

impl<S: AsRef<str>> From<(S, Value, CallOptions)> for McallDef {
    fn from((action, params, options): (S, Value, CallOptions)) -> Self {
        Self::new(action.as_ref(), params).options(options)
    }
}

/// An `mcall` call: action, params and options.
pub(crate) type Call = (String, Value, CallOptions);

/// What an `mcall` calls with: the broker, or a context for child calls.
pub(crate) trait Caller: Clone + Send + Sync + 'static {
    fn call_def(
        &self,
        action: String,
        params: Value,
        opts: CallOptions,
    ) -> impl Future<Output = Result<Value>> + Send;
}

impl Caller for ServiceBroker {
    async fn call_def(&self, action: String, params: Value, opts: CallOptions) -> Result<Value> {
        self.call_with(&action, params, opts).await
    }
}

impl Caller for Context {
    async fn call_def(&self, action: String, params: Value, opts: CallOptions) -> Result<Value> {
        self.call_with(&action, params, opts).await
    }
}

/// Calls with per-call options.
pub(crate) fn with_options<I, S>(calls: I) -> Vec<Call>
where
    I: IntoIterator<Item = (S, Value, CallOptions)>,
    S: AsRef<str>,
{
    let calls = calls.into_iter();
    calls
        .map(|(a, p, o)| (a.as_ref().to_owned(), p, o))
        .collect()
}

/// Calls of the keyed form: the keys, and the calls with the common options filled in.
pub(crate) fn keyed_calls<I, K, D>(calls: I, common: &CallOptions) -> (Vec<String>, Vec<Call>)
where
    I: IntoIterator<Item = (K, D)>,
    K: Into<String>,
    D: Into<McallDef>,
{
    let def = |(key, def): (K, D)| {
        let def = def.into();
        let opts = def.options.unwrap_or_else(|| common.clone());
        (key.into(), (def.action, def.params, opts))
    };
    calls.into_iter().map(def).unzip()
}

/// Starts the calls as tasks, so the others keep running after the first failure.
pub(crate) fn spawn_calls<C: Caller>(
    caller: &C,
    calls: Vec<Call>,
) -> Vec<JoinHandle<Result<Value>>> {
    let start = |(action, params, opts): Call| {
        let caller = caller.clone();
        tokio::spawn(async move { caller.call_def(action, params, opts).await })
    };
    calls.into_iter().map(start).collect()
}

/// Runs the calls together and returns every outcome, in order.
pub(crate) async fn settle<C: Caller>(caller: &C, calls: Vec<Call>) -> Vec<Result<Value>> {
    let start = |(action, params, opts): Call| {
        let call = caller.call_def(action, params, opts);
        async move {
            CatchPanic(std::pin::pin!(call))
                .await
                .unwrap_or_else(|payload| Err(panicked(payload)))
        }
    };
    join_all(calls.into_iter().map(start)).await
}

/// The keyed form: results by key, or the first error.
pub(crate) async fn keyed<C: Caller>(
    caller: &C,
    keys: Vec<String>,
    calls: Vec<Call>,
) -> Result<Map<String, Value>> {
    let values = all_or_first_error(spawn_calls(caller, calls)).await?;
    Ok(keys.into_iter().zip(values).collect())
}

/// The keyed form with `settled`: only the calls that succeeded, as in Moleculer.
pub(crate) async fn keyed_settled<C: Caller>(
    caller: &C,
    keys: Vec<String>,
    calls: Vec<Call>,
) -> Map<String, Value> {
    let outcomes = settle(caller, calls).await;
    let ok = |(key, outcome): (String, Result<Value>)| outcome.ok().map(|value| (key, value));
    keys.into_iter().zip(outcomes).filter_map(ok).collect()
}

impl ServiceBroker {
    /// Calls an action. The endpoint is picked right away; await the result. A handler of this
    /// node that panics unwinds into the caller's task; [`mcall`](Self::mcall) and
    /// [`mcall_settled`](Self::mcall_settled) turn it into an error.
    pub fn call<'a>(
        &'a self,
        action: &'a str,
        params: impl Into<Value>,
    ) -> impl Future<Output = Result<Value>> + Send + 'a {
        self.call_inner(action, params.into(), CallOptions::default(), None, true)
    }

    /// Calls an action with options.
    pub fn call_with<'a>(
        &'a self,
        action: &'a str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> impl Future<Output = Result<Value>> + Send + 'a {
        self.call_inner(action, params.into(), opts, None, true)
    }

    /// Calls several actions at once; fails with the first error, like Moleculer's `mcall`.
    /// As there, the other calls keep running.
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

    /// Calls several actions at once and returns every outcome (`mcall` with `settled`).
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

    /// The keyed form of Moleculer's `mcall` (`{ key: { action, params, options } }`): the
    /// results by key, or the first error. A call without options uses `common`. Each call is
    /// a [`McallDef`] or a tuple of action, params and optionally options.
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

    /// Emits a balanced event: one handler per group receives it. When a single handler of
    /// this node takes the event, its panic unwinds into the emitter's task; several are
    /// guarded from each other.
    pub async fn emit(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        self.event_inner(
            event,
            data.into(),
            EventOptions::default(),
            EventType::Emit,
            None,
            true,
        )
        .await
    }

    /// Emits a balanced event with options.
    pub async fn emit_with(
        &self,
        event: &str,
        data: impl Into<Value>,
        opts: EventOptions,
    ) -> Result<()> {
        self.event_inner(event, data.into(), opts, EventType::Emit, None, true)
            .await
    }

    /// Sends an event to every handler on every node.
    pub async fn broadcast(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        self.event_inner(
            event,
            data.into(),
            EventOptions::default(),
            EventType::Broadcast,
            None,
            true,
        )
        .await
    }

    /// Broadcasts an event with options.
    pub async fn broadcast_with(
        &self,
        event: &str,
        data: impl Into<Value>,
        opts: EventOptions,
    ) -> Result<()> {
        self.event_inner(event, data.into(), opts, EventType::Broadcast, None, true)
            .await
    }

    /// Sends an event to every handler on this node only.
    pub async fn broadcast_local(&self, event: &str, data: impl Into<Value>) -> Result<()> {
        self.broadcast_local_with(event, data, EventOptions::default())
            .await
    }

    /// Sends an event to every handler on this node only, with groups, meta, headers or
    /// `throw_error`.
    pub async fn broadcast_local_with(
        &self,
        event: &str,
        data: impl Into<Value>,
        opts: EventOptions,
    ) -> Result<()> {
        let kind = EventType::BroadcastLocal;
        self.event_inner(event, data.into(), opts, kind, None, true)
            .await
    }

    /// Broadcasts a `$` event to local handlers, as Moleculer's `broadcastLocal` does.
    pub(crate) async fn emit_internal(&self, event: &str, payload: Value) {
        if let Err(err) = self.broadcast_local(event, payload).await {
            tracing::warn!(event, %err, "internal event failed");
        }
    }

    /// [`emit_internal`](Self::emit_internal) from sync code.
    pub(crate) fn spawn_internal(&self, event: &'static str, payload: Value) {
        let broker = self.clone();
        tokio::spawn(async move { broker.emit_internal(event, payload).await });
    }

    /// Sends an event; `hooks` runs it through the middlewares' `emit` or `broadcast` first.
    /// One async fn for both: each nested async layer costs a copy of the whole future.
    pub(crate) async fn event_inner(
        &self,
        event: &str,
        data: Value,
        opts: EventOptions,
        kind: EventType,
        parent: Option<&Context>,
        hooks: bool,
    ) -> Result<()> {
        let hooked = match kind {
            EventType::Emit if hooks => self.0.outgoing.emit.as_ref(),
            EventType::Broadcast if hooks => self.0.outgoing.broadcast.as_ref(),
            EventType::BroadcastLocal if hooks => self.0.outgoing.broadcast_local.as_ref(),
            _ => None,
        };
        if let Some(send) = hooked {
            let (event, parent) = (event.to_owned(), parent.cloned());
            let req = EventRequest {
                event,
                data,
                opts,
                parent,
            };
            return send(req).await;
        }
        if let Some(metrics) = self.metrics() {
            metrics.core().count_event(kind, event);
            if matches!(
                event,
                "$broker.started" | "$broker.stopped" | "$services.changed"
            ) || event.starts_with("$node.")
            {
                metrics.broker().update(self);
            }
        }
        let broadcast = kind != EventType::Emit;
        let local_only = kind == EventType::BroadcastLocal;
        let mut base = Context::create(self, data, opts.meta, None, parent);
        if let Some(headers) = opts.headers {
            base.meta.set_headers(headers);
        }
        let hint = self.hint(&base);
        let endpoints = self
            .registry()
            .events(event, &opts.groups, broadcast, local_only, &hint);
        if endpoints.is_empty() {
            return Ok(());
        }
        // Exact subscriptions already hold the name: no allocation per event.
        let exact = endpoints
            .iter()
            .map(|ep| &ep.def.name)
            .find(|n| ***n == *event);
        base.event = Some(EventInfo {
            name: exact.cloned().unwrap_or_else(|| Arc::from(event)),
            kind,
            groups: opts.groups,
        });
        let throw = opts.throw_error;
        if kind == EventType::Emit && self.options().disable_balancer {
            let groups = endpoints
                .iter()
                .map(|ep| ep.def.group.to_string())
                .collect();
            let sent = self.emit_balanced(&base, groups).await;
            return sent.or_else(|err| swallow(err, throw));
        }
        // Only local handlers (the common case): nothing is sent, so nothing but the handlers'
        // outcome is kept across the await.
        if endpoints.iter().all(|ep| ep.handler.is_some()) {
            self.mark_local_broadcast(&mut base, kind);
            let handled = deliver_local(base, &endpoints, false).await;
            return handled.or_else(|err| swallow(err, throw));
        }
        let sent = self.send_remote_events(&base, &endpoints, broadcast).await;
        self.mark_local_broadcast(&mut base, kind);
        let handled = deliver_local(base, &endpoints, false).await;
        sent.and(handled).or_else(|err| swallow(err, throw))
    }

    /// Remote nodes got `broadcast`; as in Moleculer, the handlers here see `broadcastLocal`.
    #[inline(always)]
    fn mark_local_broadcast(&self, base: &mut Context, kind: EventType) {
        if kind == EventType::Broadcast
            && !self.options().disable_balancer
            && let Some(event) = base.event.as_mut()
        {
            event.kind = EventType::BroadcastLocal;
        }
    }
}

/// An event error is only logged, unless the emitter asked for it (`throwError`).
fn swallow(err: Error, throw: bool) -> Result<()> {
    if throw {
        return Err(err);
    }
    tracing::warn!(%err, "event not delivered");
    Ok(())
}

/// Calls the local handlers of `endpoints`, each with its own copy of `base`, and logs their
/// errors; returns the first one. `remote` is for events that came from another node: even a
/// lone handler gets a new context ID and is guarded against panics. Several handlers are
/// always guarded, so one that panics fails alone.
pub(crate) async fn deliver_local(
    base: Context,
    endpoints: &[Arc<EventEndpoint>],
    remote: bool,
) -> Result<()> {
    // One local handler and nothing sent away: the base context is not used after, so it is
    // handed over as is, keeping its ID unless it came from another node.
    if let [ep] = endpoints
        && let Some(handler) = &ep.handler
    {
        let mut ctx = base;
        if remote {
            ctx.id = ctx.broker.uid();
        }
        ctx.service = Some(ep.def.service.clone());
        let event = ctx.event.as_ref().map(|e| e.name.clone());
        // Local handlers run as they are: no guard, and no extra move of the context.
        let res = match remote {
            false => handler(ctx).await,
            true => guarded_event(handler, ctx).await,
        };
        if let Err(err) = &res {
            tracing::error!(event = event.as_deref(), %err, "event handler failed");
        }
        return res;
    }
    let deliveries = endpoints.iter().filter_map(|ep| {
        let handler = ep.handler.as_ref()?;
        let mut ctx = base.clone();
        ctx.id = ctx.broker.uid();
        ctx.service = Some(ep.def.service.clone());
        // Guarded wherever the event came from: a panic must not take the other handlers with
        // it, nor reach the emitter.
        Some(guarded_event(handler, ctx))
    });
    let mut first = Ok(());
    for err in join_all(deliveries)
        .await
        .into_iter()
        .filter_map(Result::err)
    {
        let event = base.event.as_ref().map_or("", |e| &e.name);
        tracing::error!(event, %err, "event handler failed");
        if first.is_ok() {
            first = Err(err);
        }
    }
    first
}

/// Starts an event handler from another node, guarded: a panic, while it starts or later,
/// ends it with an error, as a throw does in Moleculer.
fn guarded_event(handler: &EventHandler, ctx: Context) -> BoxFuture<Result<()>> {
    match panic::catch_unwind(AssertUnwindSafe(|| handler(ctx))) {
        Ok(fut) => Box::pin(async move {
            CatchPanic(fut)
                .await
                .unwrap_or_else(|payload| Err(panicked(payload)))
        }),
        Err(payload) => {
            let err = panicked(payload);
            Box::pin(async move { Err(err) })
        }
    }
}

/// Polls a future so that a panic in it ends it with the panic payload.
pub(crate) struct CatchPanic<F>(pub F);

impl<F: Future + Unpin> Future for CatchPanic<F> {
    type Output = std::result::Result<F::Output, Box<dyn Any + Send>>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<Self::Output> {
        let fut = &mut self.0;
        match panic::catch_unwind(AssertUnwindSafe(|| Pin::new(fut).poll(cx))) {
            Ok(poll) => poll.map(Ok),
            Err(payload) => Poll::Ready(Err(payload)),
        }
    }
}

/// The error a panicking handler answers with: not retryable, like the plain error a Moleculer
/// handler throws for a bug, so callers do not retry a failure that will come again.
pub(crate) fn panicked(payload: Box<dyn Any + Send>) -> Error {
    let text = payload.downcast_ref::<String>().map(String::as_str);
    let reason = text
        .or_else(|| payload.downcast_ref::<&str>().copied())
        .unwrap_or("unknown reason");
    tracing::error!(reason, "handler panicked");
    Error::new(format!("The handler panicked: {reason}"), 500, "")
}

/// Results of calls started as tasks, or the first error; the other tasks keep running.
pub(crate) async fn all_or_first_error(
    tasks: Vec<JoinHandle<Result<Value>>>,
) -> Result<Vec<Value>> {
    let joined = tasks.into_iter().map(|task| async move {
        task.await
            .unwrap_or_else(|err| Err(Error::new(format!("call panicked: {err}"), 500, "")))
    });
    try_join_all(joined).await
}
