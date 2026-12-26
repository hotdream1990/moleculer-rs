// Ported from moleculerjs/moleculer src/service-broker.js (call) and
// src/middlewares/{retry,circuit-breaker,fallback}.js

use std::{
    future::Future,
    pin::Pin,
    sync::Arc,
    time::{Duration, Instant},
};

use futures_util::{FutureExt, future::Either};

use serde_json::{Map, Value, json};

use crate::{
    CallOptions, CallRequest, CircuitBreaker, Context, Error, FallbackHandler, Meta, Result,
    ServiceBroker, Stream,
    context::Fallback,
    fault::{Change, FaultMetrics},
    metrics::Metric,
    registry::ActionEndpoint,
    strategy::Hint,
};

impl ServiceBroker {
    /// Calls an action that answers with a stream ([`Context::reply_stream`]).
    pub async fn call_stream(
        &self,
        action: &str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> Result<Stream> {
        let (_, stream) = self
            .call_full(action, params.into(), opts, None, false)
            .await?;
        stream.ok_or_else(|| Error::server(format!("'{action}' did not answer with a stream")))
    }

    /// A call; `hooks` runs it through the middlewares' `call` hooks first. An action that
    /// answered with a stream fails the call: [`call_stream`](Self::call_stream) returns it.
    #[inline(always)]
    pub(crate) fn call_inner<'a>(
        &'a self,
        action: &'a str,
        params: Value,
        opts: CallOptions,
        parent: Option<&'a Context>,
        hooks: bool,
    ) -> impl Future<Output = Result<Value>> + Send + 'a {
        let call = self.call_full(action, params, opts, parent, hooks);
        call.map(|res| res.and_then(without_stream))
    }

    /// Picks the endpoint right away, as Moleculer does, and returns the request. The common
    /// case is the bare `invoke` future; retries, fallbacks and errors are boxed. Inlined, so a
    /// call with default options drops the option checks.
    #[inline(always)]
    pub(crate) fn call_full<'a>(
        &'a self,
        action: &'a str,
        params: Value,
        opts: CallOptions,
        parent: Option<&'a Context>,
        hooks: bool,
    ) -> impl Future<Output = Result<(Value, Option<Stream>)>> + Send + 'a {
        // Through the middlewares on the boxed path, so plain calls keep their future as is.
        if let Some(call) = self.0.outgoing.call.as_ref().filter(|_| hooks) {
            let slot = opts.reply.clone();
            let req = CallRequest {
                action: action.to_owned(),
                params,
                opts,
                parent: parent.cloned(),
            };
            let res = call(req);
            return Either::Left(boxed(async move {
                let value = res.await?;
                let stream = slot.and_then(|s| s.lock().unwrap_or_else(|e| e.into_inner()).take());
                Ok((value, stream))
            }));
        }
        // Moleculer calls without params get `{}`.
        let params = if params.is_null() {
            Value::Object(Map::new())
        } else {
            params
        };
        if self
            .0
            .options
            .retry_policy
            .as_ref()
            .is_some_and(|p| p.enabled)
            || opts.fallback.as_ref().is_some_and(Fallback::applies)
        {
            let call = self.call_resilient(action, params, opts, parent, None);
            return Either::Left(boxed(call));
        }
        let mut ctx = Context::create(self, params, opts.meta, opts.timeout, parent);
        ctx.stream = opts.stream;
        if let Some(headers) = opts.headers {
            ctx.meta.set_headers(headers);
        }
        ctx.apply_ids(&opts.request_id, &opts.caller);
        ctx.apply_tracking(opts.tracking);
        ctx.apply_retries(opts.retries);
        let ep = match self.endpoint(action, opts.node_id.as_deref(), &ctx) {
            Ok(ep) => ep,
            Err(err) => return Either::Left(boxed(async { Err(err) })),
        };
        self.bind(&mut ctx, &ep, opts.node_id.is_none());
        // The action has a retry policy of its own: go the resilient way from the start.
        if ep.def.retry_policy.as_ref().is_some_and(|p| p.enabled) {
            let params = ctx.params.clone();
            let opts = CallOptions {
                meta: Some(ctx.meta.to_map()),
                headers: Some(ctx.meta.headers()),
                stream: ctx.stream.clone(),
                ..opts
            };
            // The first attempt takes this pick: another one would skip the balancer's turn.
            let first = Some((ep, ctx));
            let call = self.call_resilient(action, params, opts, parent, first);
            return Either::Left(boxed(call));
        }
        let Some(fallback) = ep.fallback.clone() else {
            if self.breaker(&ep).is_some() {
                return Either::Left(boxed(self.invoke(ep, ctx, parent)));
            }
            return Either::Right(start(&ep, ctx, parent));
        };
        Either::Left(boxed(async move {
            let copy = ctx.clone();
            let (service, name) = (ep.def.service.clone(), ep.def.name.clone());
            match self.invoke(ep, ctx, parent).await {
                Err(err) => {
                    tracing::warn!(action, %err, "call failed, running action fallback");
                    self.count_fault(|f| &f.fallback, &[("service", &service), ("action", &name)]);
                    recover(&fallback, copy, err, parent).await
                }
                res => res,
            }
        }))
    }

    /// Calls with retries, and the per-call or action fallback. `first`: the endpoint already
    /// picked for the first attempt, with its context.
    async fn call_resilient(
        &self,
        action: &str,
        params: Value,
        mut opts: CallOptions,
        parent: Option<&Context>,
        mut first: Option<(Arc<ActionEndpoint>, Context)>,
    ) -> Result<(Value, Option<Stream>)> {
        // As in Moleculer, a falsy `fallbackResponse` is none.
        let fallback = opts.fallback.take().filter(Fallback::applies);
        let mut policy = self.0.options.retry_policy.filter(|p| p.enabled);
        // A second attempt would send what the first one left of the stream.
        let streamed = opts.stream.is_some();
        let mut attempt = 0;
        // Last endpoint that failed, with a copy of the context for its fallback.
        let mut failed = None;
        let err = loop {
            let (ep, ctx) = match first.take() {
                Some(first) => first,
                None => {
                    let meta = opts.meta.clone();
                    let mut ctx = Context::create(self, params.clone(), meta, opts.timeout, parent);
                    ctx.stream = opts.stream.clone();
                    if let Some(headers) = &opts.headers {
                        ctx.meta.set_headers(headers.clone());
                    }
                    ctx.apply_ids(&opts.request_id, &opts.caller);
                    ctx.apply_tracking(opts.tracking);
                    ctx.apply_retries(opts.retries);
                    let ep = match self.endpoint(action, opts.node_id.as_deref(), &ctx) {
                        Ok(ep) => ep,
                        Err(err) => break err,
                    };
                    self.bind(&mut ctx, &ep, opts.node_id.is_none());
                    (ep, ctx)
                }
            };
            // Every attempt belongs to the same request.
            if opts.request_id.is_none() {
                opts.request_id = Some(ctx.request_id.clone());
            }
            // The action's own policy replaces the broker's, as in Moleculer.
            if let Some(own) = ep.def.retry_policy {
                policy = own.enabled.then_some(own);
            }
            let wanted = ep.fallback.is_some() || matches!(fallback, Some(Fallback::Handler(_)));
            let copy = wanted.then(|| ctx.clone());
            let err = match self.invoke(ep.clone(), ctx, parent).await {
                Ok(res) => return Ok(res),
                Err(err) => err,
            };
            failed = Some((ep, copy));
            let retries = policy.map_or(0, |p| opts.retries.unwrap_or(p.retries));
            let retry = !streamed && policy.is_some_and(|p| (p.check)(&err));
            if retry && let Some((ep, _)) = &failed {
                let labels = [("service", &*ep.def.service), ("action", &*ep.def.name)];
                self.count_fault(|f| &f.retry, &labels);
            }
            match policy {
                Some(policy) if retry && attempt < retries => {
                    attempt += 1;
                    let delay = policy.backoff(attempt);
                    tracing::warn!(action, attempt, ?delay, "retrying call");
                    tokio::time::sleep(delay).await;
                }
                _ => break err,
            }
        };
        // As in Moleculer, fallbacks cover failed requests, not a missing first endpoint.
        let Some((ep, copy)) = failed else {
            return Err(err);
        };
        if let Some(fallback) = fallback {
            tracing::warn!(action, %err, "call failed, returning fallback response");
            self.count_fault(|f| &f.fallback, &[("action", &ep.def.name)]);
            return match (fallback, copy) {
                (Fallback::Value(value), _) => Ok((value, None)),
                (Fallback::Handler(handler), Some(ctx)) => {
                    recover(&handler, ctx, err, parent).await
                }
                (Fallback::Handler(_), None) => Err(err),
            };
        }
        match (&ep.fallback, copy) {
            (Some(fallback), Some(ctx)) => {
                tracing::warn!(action, %err, "call failed, running action fallback");
                let labels = [("service", &*ep.def.service), ("action", &*ep.def.name)];
                self.count_fault(|f| &f.fallback, &labels);
                recover(fallback, ctx, err, parent).await
            }
            _ => Err(err),
        }
    }

    fn endpoint(
        &self,
        action: &str,
        node_id: Option<&str>,
        ctx: &Context,
    ) -> Result<Arc<ActionEndpoint>> {
        let usable = |ep: &ActionEndpoint| self.breaker(ep).is_none_or(|_| ep.circuit.available());
        let breaker = self.0.options.circuit_breaker.is_some_and(|cb| cb.enabled);
        self.registry()
            .action(action, node_id, &self.hint(ctx), breaker, usable)
            .inspect_err(|err| tracing::warn!("{}", err.message))
    }

    /// The circuit breaker of an endpoint: its action's own, else the broker's.
    fn breaker<'e>(&'e self, ep: &'e ActionEndpoint) -> Option<&'e CircuitBreaker> {
        let own = ep.def.circuit_breaker.as_ref();
        own.or(self.0.options.circuit_breaker.as_ref())
            .filter(|cb| cb.enabled)
    }

    /// Points a context at the endpoint that will serve it. Without the balancer, a remote
    /// call with no node given has no target: the transporter picks the node.
    fn bind(&self, ctx: &mut Context, ep: &ActionEndpoint, any_node: bool) {
        let balanced = self.0.options.disable_balancer && any_node && !ep.local;
        ctx.node_id = match balanced && ctx.stream.is_none() {
            true => Arc::from(""),
            false => ep.node_id.clone(),
        };
        ctx.action = Some(ep.def.name.clone());
        ctx.service = Some(ep.def.service.clone());
    }

    /// Shard key and node load source for the balancing strategy.
    pub(crate) fn hint(&self, ctx: &Context) -> Hint<'_> {
        Hint {
            key: self.0.options.strategy.shard_key(&ctx.params, &ctx.meta),
            broker: Some(self),
        }
    }

    async fn invoke(
        &self,
        ep: Arc<ActionEndpoint>,
        ctx: Context,
        parent: Option<&Context>,
    ) -> Result<(Value, Option<Stream>)> {
        let meta = ctx.meta.clone();
        let res = match self.breaker(&ep).copied() {
            None => (ep.handler)(ctx).await,
            Some(cb) => {
                self.circuit_changed(&ep, ep.circuit.enter(), cb.half_open_time);
                let node = ctx.node_id.clone();
                let timeout = ctx
                    .timeout
                    .or(ep.def.timeout)
                    .or(self.0.options.request_timeout)
                    .filter(|t| !t.is_zero());
                let started = Instant::now();
                // A deadline of the parent cut this call shorter than the action allows.
                let cut = timeout.is_some_and(|t| {
                    let own = ep.def.timeout.or(self.0.options.request_timeout);
                    own.filter(|o| !o.is_zero()).is_none_or(|own| t < own)
                        && parent
                            .and_then(|p| p.deadline)
                            .is_some_and(|d| started + t >= d)
                });
                let local = ep.local;
                let res = (ep.handler)(ctx).await;
                let change = match &res {
                    Ok(_) => ep.circuit.record(&cb, false),
                    // A timeout that fired here. In Moleculer a remote node times out too and
                    // answers with an error that counts; its answer is dropped here, so the
                    // timeout counts instead. A local one, or one the parent cut short, is
                    // neither a failure nor a success.
                    Err(err)
                        if err.kind == "REQUEST_TIMEOUT"
                            && err.node_id.is_none()
                            && timeout.is_some_and(|t| started.elapsed() >= t) =>
                    {
                        match !local && !cut && (cb.check)(err) {
                            true => ep.circuit.record(&cb, true),
                            false => None,
                        }
                    }
                    // Errors relayed from a third node do not count against this endpoint.
                    Err(err)
                        if (cb.check)(err)
                            && err.node_id.as_deref().is_none_or(|n| *n == *node) =>
                    {
                        ep.circuit.record(&cb, true)
                    }
                    Err(_) => None,
                };
                self.circuit_changed(&ep, change, cb.half_open_time);
                res
            }
        };
        finish(res, &meta, parent)
    }

    /// Adds one to a fault tolerance counter; free without metrics.
    pub(crate) fn count_fault(
        &self,
        pick: fn(&FaultMetrics) -> &Arc<Metric>,
        labels: &[(&str, &str)],
    ) {
        if let Some(registry) = self.metrics() {
            pick(&registry.core().fault).increment(labels, 1.0);
        }
    }

    /// Arms the half-open timer, sets the metrics and broadcasts the event of a circuit change.
    fn circuit_changed(
        &self,
        ep: &Arc<ActionEndpoint>,
        change: Option<Change>,
        half_open_time: Duration,
    ) {
        let Some(change) = change else {
            return;
        };
        if let Some(timer) = change.timer {
            let (broker, ep) = (self.clone(), ep.clone());
            tokio::spawn(async move {
                tokio::time::sleep(half_open_time).await;
                let change = ep.circuit.half_open(timer);
                broker.circuit_changed(&ep, change, half_open_time);
            });
        }
        let Some(event) = change.event else {
            return;
        };
        if let Some(registry) = self.metrics() {
            let fault = &registry.core().fault;
            let labels = [
                ("affectedNodeID", &*ep.node_id),
                ("service", &*ep.def.service),
                ("action", &*ep.def.name),
            ];
            let (opened, half_opened) = match event {
                "$circuit-breaker.opened" => (Some(1.0), None),
                "$circuit-breaker.half-opened" => (Some(0.0), Some(1.0)),
                _ => (Some(0.0), Some(0.0)),
            };
            if let Some(value) = opened {
                fault.opened_active.set(&labels, value);
            }
            if let Some(value) = half_opened {
                fault.half_opened_active.set(&labels, value);
            }
            if event == "$circuit-breaker.opened" {
                fault.opened_total.increment(&labels, 1.0);
            }
        }
        let mut data = json!({
            "nodeID": ep.node_id,
            "service": ep.def.service,
            "action": ep.def.name,
        });
        if let Some((failures, count)) = change.stats {
            data["failures"] = failures.into();
            data["count"] = count.into();
            data["rate"] = (f64::from(failures) / f64::from(count)).into();
        }
        tracing::warn!(event, node = %ep.node_id, action = %ep.def.name, "circuit breaker");
        let broker = self.clone();
        tokio::spawn(async move {
            if let Err(err) = broker.broadcast(event, data).await {
                tracing::warn!(%err, "circuit breaker event not sent");
            }
        });
    }
}

/// The value of an answer; a plain call cannot carry the stream an action answered with.
#[inline]
pub(crate) fn without_stream((value, stream): (Value, Option<Stream>)) -> Result<Value> {
    match stream {
        None => Ok(value),
        Some(_) => Err(answered_with_stream()),
    }
}

#[cold]
fn answered_with_stream() -> Error {
    Error::server("The action answered with a stream; use call_stream to get it")
}

/// Runs a fallback for a failed request: its meta and reply stream reach the caller, as the
/// handler's would.
pub(crate) async fn recover(
    fallback: &FallbackHandler,
    ctx: Context,
    err: Error,
    parent: Option<&Context>,
) -> Result<(Value, Option<Stream>)> {
    let meta = ctx.meta.clone();
    // A stream the failed handler set is not the fallback's answer.
    meta.take_reply();
    let res = fallback(ctx, err).await;
    finish(res, &meta, parent)
}

type Boxed<'a> = Pin<Box<dyn Future<Output = Result<(Value, Option<Stream>)>> + Send + 'a>>;

fn boxed<'a>(fut: impl Future<Output = Result<(Value, Option<Stream>)>> + Send + 'a) -> Boxed<'a> {
    Box::pin(fut)
}

/// Runs the handler now, as Moleculer does, and returns a small future for its answer.
fn start<'a>(
    ep: &ActionEndpoint,
    ctx: Context,
    parent: Option<&'a Context>,
) -> impl Future<Output = Result<(Value, Option<Stream>)>> + Send + use<'a> {
    let meta = ctx.meta.clone();
    let answer = (ep.handler)(ctx);
    async move { finish(answer.await, &meta, parent) }
}

/// Merges the meta back into the parent and picks up a reply stream.
fn finish(
    res: Result<Value>,
    meta: &Meta,
    parent: Option<&Context>,
) -> Result<(Value, Option<Stream>)> {
    if let Some(parent) = parent {
        parent.meta.extend(meta.to_map());
    }
    res.map(|value| (value, meta.take_reply()))
}
