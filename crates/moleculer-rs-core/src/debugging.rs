// Ported from moleculerjs/moleculer src/middlewares/debugging/action-logger.js and transit-logger.js

use std::sync::Arc;

use crate::{
    ActionDef, ActionHandler, BalancedSubscription, BoxFuture, Cluster, Incoming, Middleware,
    PacketType, Result, Subscription, Transporter, pattern::matches,
};

/// Logs every action call and its answer at `info`, as Moleculer's `ActionLogger` middleware.
/// Add it with [`BrokerBuilder::middleware`](crate::BrokerBuilder::middleware).
#[derive(Debug, Clone)]
pub struct ActionLogger {
    params: bool,
    meta: bool,
    response: bool,
    whitelist: Vec<String>,
}

impl Default for ActionLogger {
    fn default() -> Self {
        Self {
            params: false,
            meta: false,
            response: false,
            whitelist: vec!["**".into()],
        }
    }
}

impl ActionLogger {
    /// Logs calls without params, meta or responses, as Moleculer does by default.
    pub fn new() -> Self {
        Self::default()
    }

    /// Also logs the params.
    pub fn params(mut self, on: bool) -> Self {
        self.params = on;
        self
    }

    /// Also logs the meta.
    pub fn meta(mut self, on: bool) -> Self {
        self.meta = on;
        self
    }

    /// Also logs the responses.
    pub fn response(mut self, on: bool) -> Self {
        self.response = on;
        self
    }

    /// Logs only actions matching these patterns (default `**`).
    pub fn whitelist(mut self, patterns: Vec<String>) -> Self {
        self.whitelist = patterns;
        self
    }

    /// `remote`: the handler of a call to another node, which is always a call made here.
    fn wrap(&self, next: ActionHandler, action: &ActionDef, remote: bool) -> ActionHandler {
        if !self.whitelist.iter().any(|p| matches(&action.name, p)) {
            return next;
        }
        let (opts, name) = (self.clone(), action.name.clone());
        Arc::new(move |ctx| {
            // Moleculer logs the calls made on this node, not the requests other nodes send it.
            if !remote && *ctx.node_id != *ctx.broker.node_id() {
                return next(ctx);
            }
            let (params, meta) = (opts.params.then(|| ctx.params.clone()), opts.meta);
            let meta = meta.then(|| ctx.meta.to_map());
            tracing::info!(target: "moleculer_rs::action", action = %name, ?params, ?meta, "calling action");
            let (fut, name, response) = (next(ctx), name.clone(), opts.response);
            Box::pin(async move {
                let res = fut.await;
                match &res {
                    Ok(value) if response => {
                        tracing::info!(target: "moleculer_rs::action", action = %name, %value, "response received");
                    }
                    Ok(_) => {
                        tracing::info!(target: "moleculer_rs::action", action = %name, "response received")
                    }
                    Err(err) => {
                        tracing::info!(target: "moleculer_rs::action", action = %name, %err, "error received")
                    }
                }
                res
            })
        })
    }
}

impl Middleware for ActionLogger {
    fn local_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.wrap(next, action, false)
    }

    fn remote_action(&self, next: ActionHandler, action: &ActionDef) -> ActionHandler {
        self.wrap(next, action, true)
    }
}

/// Logs every packet sent and received at `info`, as Moleculer's `TransitLogger` middleware.
/// Wrap the transporter with it, e.g. `TransitLogger::new(Nats::new(url))`.
pub struct TransitLogger<T> {
    inner: T,
    data: bool,
    skip: Arc<Vec<PacketType>>,
}

impl<T> TransitLogger<T> {
    /// Logs all packets but heartbeats, without their data, as Moleculer does by default.
    pub fn new(inner: T) -> Self {
        Self {
            inner,
            data: false,
            skip: Arc::new(vec![PacketType::Heartbeat]),
        }
    }

    /// Also logs the packet data, as text.
    pub fn data(mut self, on: bool) -> Self {
        self.data = on;
        self
    }

    /// Packet types not to log (default: heartbeats).
    pub fn skip(mut self, kinds: Vec<PacketType>) -> Self {
        self.skip = Arc::new(kinds);
        self
    }
}

/// The packet type of a topic: the first part after the prefix that names one, since the
/// namespace in the prefix may hold dots itself.
fn topic_kind(topic: &str) -> Option<PacketType> {
    use PacketType::*;
    const ALL: [PacketType; 9] = [
        Event, Request, Response, Discover, Info, Disconnect, Heartbeat, Ping, Pong,
    ];
    topic.split('.').skip(1).find_map(|part| {
        let part = part.strip_suffix('B').unwrap_or(part);
        ALL.into_iter().find(|k| k.as_str() == part)
    })
}

impl<T: Transporter> Transporter for TransitLogger<T> {
    fn balances(&self) -> bool {
        self.inner.balances()
    }

    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        self.inner.subscribe_balanced(subscriptions)
    }

    fn discovery(&self) -> bool {
        self.inner.discovery()
    }

    fn attach(&self, cluster: Cluster) {
        self.inner.attach(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let (skip, data) = (self.skip.clone(), self.data);
        let logged: Incoming = Arc::new(move |kind, bytes| {
            if !skip.contains(&kind) {
                let text = data.then(|| String::from_utf8_lossy(bytes).into_owned());
                tracing::info!(target: "moleculer_rs::transit", ?kind, bytes = bytes.len(), data = text, "packet received");
            }
            incoming(kind, bytes);
        });
        self.inner.connect(subscriptions, logged)
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let skipped = topic_kind(&topic).is_some_and(|k| self.skip.contains(&k));
        if !skipped {
            let text = self
                .data
                .then(|| String::from_utf8_lossy(&data).into_owned());
            tracing::info!(target: "moleculer_rs::transit", %topic, bytes = data.len(), data = text, "packet sent");
        }
        self.inner.publish(topic, data)
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        self.inner.disconnect()
    }
}
