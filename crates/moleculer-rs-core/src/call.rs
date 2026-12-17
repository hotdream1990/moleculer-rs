// Ported from moleculerjs/moleculer src/service-broker.js (call) and
// src/middlewares/{retry,circuit-breaker,fallback}.js

use std::{future::Future, pin::Pin, sync::Arc};

use futures_util::{FutureExt, future::Either};

use serde_json::{Map, Value, json};

use crate::{
    CallOptions, CallRequest, CircuitBreaker, Context, Error, Meta, Result, ServiceBroker, Stream,
    fault::Change, registry::ActionEndpoint, strategy::Hint,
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

    /// A call; `hooks` runs it through the middlewares' `call` hooks first.
    pub(crate) fn call_inner<'a>(
        &'a self,
        action: &'a str,
        params: Value,
        opts: CallOptions,
        parent: Option<&'a Context>,
        hooks: bool,
    ) -> impl Future<Output = Result<Value>> + Send + 'a {
        let call = self.call_full(action, params, opts, parent, hooks);
        call.map(|res| res.map(|(value, _)| value))
    }

    /// Picks the endpoint right away, as Moleculer does, and returns the request. The common
    /// case is the bare `invoke` future; retries, fallbacks and errors are boxed.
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
            let req = CallRequest {
                action: action.to_owned(),
                params,
                opts,
                parent: parent.cloned(),
            };
            let res = call(req);
            return Either::Left(boxed(async move { Ok((res.await?, None)) }));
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
            || opts.fallback.is_some()
        {
            return Either::Left(boxed(self.call_resilient(action, params, opts, parent)));
        }
        let mut ctx = Context::create(self, params, opts.meta, opts.timeout, parent);
        ctx.stream = opts.stream;
        if let Some(headers) = opts.headers {
            ctx.meta.set_headers(headers);
        }
        ctx.apply_ids(&opts.request_id, &opts.caller);
        let ep = match self.endpoint(action, opts.node_id.as_deref(), &ctx) {
            Ok(ep) => ep,
            Err(err) => return Either::Left(boxed(async { Err(err) })),
        };
        self.bind(&mut ctx, &ep, opts.node_id.is_none());
        // The action has a retry policy of its own: go the resilient way from the start.
        if ep.def.retry_policy.as_ref().is_some_and(|p| p.enabled) {
            let params = std::mem::take(&mut ctx.params);
            let opts = CallOptions {
                meta: Some(ctx.meta.to_map()),
                headers: Some(ctx.meta.headers()),
                stream: ctx.stream.take(),
                ..opts
            };
            return Either::Left(boxed(self.call_resilient(action, params, opts, parent)));
        }
        let Some(fallback) = ep.fallback.clone() else {
            if self.breaker(&ep).is_some() {
                return Either::Left(boxed(self.invoke(ep, ctx, parent)));
            }
            return Either::Right(start(&ep, ctx, parent));
        };
        Either::Left(boxed(async move {
            let copy = ctx.clone();
            match self.invoke(ep, ctx, parent).await {
                Err(err) => {
                    tracing::warn!(action, %err, "call failed, running action fallback");
                    Ok((fallback(copy, err).await?, None))
                }
                res => res,
            }
        }))
    }

    /// Calls with retries, and the per-call or action fallback.
    async fn call_resilient(
        &self,
        action: &str,
        params: Value,
        opts: CallOptions,
        parent: Option<&Context>,
    ) -> Result<(Value, Option<Stream>)> {
        let mut policy = self.0.options.retry_policy.filter(|p| p.enabled);
        let mut attempt = 0;
        // Last endpoint that failed, with a copy of the context for its fallback.
        let mut failed = None;
        let err = loop {
            let meta = opts.meta.clone();
            let mut ctx = Context::create(self, params.clone(), meta, opts.timeout, parent);
            ctx.stream = opts.stream.clone();
            if let Some(headers) = &opts.headers {
                ctx.meta.set_headers(headers.clone());
            }
            ctx.apply_ids(&opts.request_id, &opts.caller);
            let ep = match self.endpoint(action, opts.node_id.as_deref(), &ctx) {
                Ok(ep) => ep,
                Err(err) => break err,
            };
            // The action's own policy replaces the broker's, as in Moleculer.
            if let Some(own) = ep.def.retry_policy {
                policy = own.enabled.then_some(own);
            }
            self.bind(&mut ctx, &ep, opts.node_id.is_none());
            let copy = ep.fallback.as_ref().map(|_| ctx.clone());
            let err = match self.invoke(ep.clone(), ctx, parent).await {
                Ok(res) => return Ok(res),
                Err(err) => err,
            };
            failed = Some((ep, copy));
            let retries = policy.map_or(0, |p| opts.retries.unwrap_or(p.retries));
            match policy {
                Some(policy) if attempt < retries && (policy.check)(&err) => {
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
        if let Some(value) = opts.fallback {
            tracing::warn!(action, %err, "call failed, returning fallback response");
            return Ok((value, None));
        }
        match (&ep.fallback, copy) {
            (Some(fallback), Some(ctx)) => {
                tracing::warn!(action, %err, "call failed, running action fallback");
                Ok((fallback(ctx, err).await?, None))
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
        let usable =
            |ep: &ActionEndpoint| self.breaker(ep).is_none_or(|cb| ep.circuit.available(cb));
        self.registry()
            .action(action, node_id, &self.hint(ctx), usable)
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
                self.circuit_changed(&ep, ep.circuit.enter());
                let node = ctx.node_id.clone();
                let res = (ep.handler)(ctx).await;
                let change = match &res {
                    Ok(_) => ep.circuit.record(&cb, false),
                    // Errors relayed from a third node do not count against this endpoint.
                    Err(err)
                        if (cb.check)(err)
                            && err.node_id.as_deref().is_none_or(|n| *n == *node) =>
                    {
                        ep.circuit.record(&cb, true)
                    }
                    Err(_) => None,
                };
                self.circuit_changed(&ep, change);
                res
            }
        };
        finish(res, &meta, parent)
    }

    fn circuit_changed(&self, ep: &ActionEndpoint, change: Option<Change>) {
        let Some(change) = change else {
            return;
        };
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
        tracing::warn!(event = change.event, node = %ep.node_id, action = %ep.def.name, "circuit breaker");
        let broker = self.clone();
        tokio::spawn(async move {
            if let Err(err) = broker.broadcast(change.event, data).await {
                tracing::warn!(%err, "circuit breaker event not sent");
            }
        });
    }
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
