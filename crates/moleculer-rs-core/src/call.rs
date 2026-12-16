// Ported from moleculerjs/moleculer src/service-broker.js (call) and
// src/middlewares/{retry,circuit-breaker,fallback}.js

use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::{
    CallOptions, Context, Error, Result, ServiceBroker, Stream, fault::Change,
    registry::ActionEndpoint, strategy::Hint,
};

impl ServiceBroker {
    /// Calls an action that answers with a stream ([`Context::reply_stream`]).
    pub async fn call_stream(
        &self,
        action: &str,
        params: impl Into<Value>,
        opts: CallOptions,
    ) -> Result<Stream> {
        let (_, stream) = self.call_full(action, params.into(), opts, None).await?;
        stream.ok_or_else(|| Error::server(format!("'{action}' did not answer with a stream")))
    }

    pub(crate) async fn call_inner(
        &self,
        action: &str,
        params: Value,
        opts: CallOptions,
        parent: Option<&Context>,
    ) -> Result<Value> {
        let (value, _) = self.call_full(action, params, opts, parent).await?;
        Ok(value)
    }

    /// Picks an endpoint and calls it; retries and fallbacks wrap the whole request.
    async fn call_full(
        &self,
        action: &str,
        params: Value,
        mut opts: CallOptions,
        parent: Option<&Context>,
    ) -> Result<(Value, Option<Stream>)> {
        // Moleculer calls without params get `{}`.
        let mut params = if params.is_null() {
            Value::Object(Map::new())
        } else {
            params
        };
        let policy = self.0.options.retry_policy;
        let retries = policy.map_or(0, |p| opts.retries.unwrap_or(p.retries));
        let mut attempt = 0;
        // Last endpoint that failed, with a copy of the context for its fallback.
        let mut failed = None;
        let err = loop {
            let last = attempt >= retries;
            let (p, meta) = if last {
                (std::mem::take(&mut params), opts.meta.take())
            } else {
                (params.clone(), opts.meta.clone())
            };
            let mut ctx = Context::create(self, p, meta, opts.timeout, parent);
            ctx.stream = opts.stream.clone();
            let ep = match self.endpoint(action, opts.node_id.as_deref(), &ctx) {
                Ok(ep) => ep,
                Err(err) => break err,
            };
            ctx.node_id = ep.node_id.clone();
            ctx.action = Some(ep.def.name.clone());
            ctx.service = Some(ep.def.service.clone());
            let copy = ep.fallback.as_ref().map(|_| ctx.clone());
            let reply = ctx.reply.clone();
            let err = match self.invoke(&ep, ctx, parent).await {
                Ok(res) => return Ok((res, reply.take())),
                Err(err) => err,
            };
            failed = Some((ep, copy));
            match policy {
                Some(policy) if !last && (policy.check)(&err) => {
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
        let cb = self.0.options.circuit_breaker.as_ref();
        let usable = |ep: &ActionEndpoint| cb.is_none_or(|cb| ep.circuit.available(cb));
        self.registry()
            .action(action, node_id, &self.hint(ctx), usable)
            .inspect_err(|err| tracing::warn!("{}", err.message))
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
        ep: &Arc<ActionEndpoint>,
        ctx: Context,
        parent: Option<&Context>,
    ) -> Result<Value> {
        let meta = ctx.meta.clone();
        let res = match &self.0.options.circuit_breaker {
            None => (ep.handler)(ctx).await,
            Some(cb) => {
                self.circuit_changed(ep, ep.circuit.enter());
                let node = ctx.node_id.clone();
                let res = (ep.handler)(ctx).await;
                let change = match &res {
                    Ok(_) => ep.circuit.record(cb, false),
                    // Errors relayed from a third node do not count against this endpoint.
                    Err(err)
                        if (cb.check)(err)
                            && err.node_id.as_deref().is_none_or(|n| *n == *node) =>
                    {
                        ep.circuit.record(cb, true)
                    }
                    Err(_) => None,
                };
                self.circuit_changed(ep, change);
                res
            }
        };
        if let Some(parent) = parent {
            parent.meta.extend(meta.to_map());
        }
        res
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
