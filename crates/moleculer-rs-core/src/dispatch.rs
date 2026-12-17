// Ported from moleculerjs/moleculer src/service-broker.js (call, emit, broadcast)

use std::{future::Future, sync::Arc};

use futures_util::future::{join_all, try_join_all};
use serde_json::Value;

use crate::{
    CallOptions, Context, EventInfo, EventOptions, EventRequest, EventType, Result, ServiceBroker,
    registry::EventEndpoint,
};

impl ServiceBroker {
    /// Calls an action. The endpoint is picked right away; await the result.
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
        let tasks = calls.into_iter().map(|(action, params, opts)| {
            let (broker, action) = (self.clone(), action.as_ref().to_owned());
            tokio::spawn(async move { broker.call_with(&action, params, opts).await })
        });
        all_or_first_error(tasks.collect()).await
    }

    /// Calls several actions at once and returns every outcome (`mcall` with `settled`).
    pub async fn mcall_settled<I, S>(&self, calls: I) -> Vec<Result<Value>>
    where
        I: IntoIterator<Item = (S, Value)>,
        S: AsRef<str>,
    {
        let (names, params): (Vec<S>, Vec<Value>) = calls.into_iter().unzip();
        let calls = names.iter().zip(params);
        join_all(calls.map(|(a, p)| self.call(a.as_ref(), p))).await
    }

    /// Emits a balanced event: one handler per group receives it.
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
        let opts = EventOptions::default();
        self.event_inner(
            event,
            data.into(),
            opts,
            EventType::BroadcastLocal,
            None,
            true,
        )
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
            if matches!(event, "$broker.started" | "$services.changed")
                || event.starts_with("$node.")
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
        let sent = match endpoints.iter().any(|ep| ep.handler.is_none()) {
            true => self.send_remote_events(&base, &endpoints, broadcast).await,
            false => Ok(()),
        };
        let handled = deliver_local(base, &endpoints, false).await;
        sent.and(handled).or_else(|err| swallow(err, throw))
    }
}

/// An event error is only logged, unless the emitter asked for it (`throwError`).
fn swallow(err: crate::Error, throw: bool) -> Result<()> {
    if throw {
        return Err(err);
    }
    tracing::warn!(%err, "event not delivered");
    Ok(())
}

/// Calls the local handlers of `endpoints`, each with its own copy of `base`, and logs their
/// errors; returns the first one. `fresh_id` gives even a lone handler a new context ID, as
/// for events that came from another node.
pub(crate) async fn deliver_local(
    base: Context,
    endpoints: &[Arc<EventEndpoint>],
    fresh_id: bool,
) -> Result<()> {
    // One local handler and nothing sent away: the base context is not used after, so it is
    // handed over as is, keeping its ID unless asked otherwise.
    if let [ep] = endpoints
        && let Some(handler) = &ep.handler
    {
        let mut ctx = base;
        if fresh_id {
            ctx.id = ctx.broker.uid();
        }
        ctx.service = Some(ep.def.service.clone());
        let event = ctx.event.as_ref().map(|e| e.name.clone());
        let res = handler(ctx).await;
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
        Some(handler(ctx))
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

/// Results of calls started as tasks, or the first error; the other tasks keep running.
pub(crate) async fn all_or_first_error(
    tasks: Vec<tokio::task::JoinHandle<Result<Value>>>,
) -> Result<Vec<Value>> {
    let joined = tasks.into_iter().map(|task| async move {
        task.await
            .unwrap_or_else(|err| Err(crate::Error::server(format!("call panicked: {err}"))))
    });
    try_join_all(joined).await
}
