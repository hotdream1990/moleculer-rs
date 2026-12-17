//! AMQP 0-9-1 (RabbitMQ) transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `amqp` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/amqp.js

mod queues;

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use futures_util::StreamExt;
use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties,
    options::{BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions},
    types::FieldTable,
};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, PacketType, Result, Subscription,
    Transporter,
};
use queues::{QueueConfig, bind_exchange, declare_balanced_queue, declare_queue, targeted};
use tokio::task::JoinHandle;

/// How often the connection is checked, and the wait between reconnect attempts.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);
const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const DISCONNECT_WAIT: Duration = Duration::from_secs(2);

/// AMQP transporter, wire-compatible with the Moleculer JS `AmqpTransporter`.
///
/// Targeted packets go to a queue named like the topic, broadcasts to a fanout exchange
/// with one queue per node. Requests are acknowledged.
///
/// The queues are declared with the JS defaults, so Moleculer JS and moleculer-rs nodes can
/// share them; `event_time_to_live`, `heartbeat_time_to_live` and `auto_delete_queues` change
/// the declare arguments, and must be set alike on every node.
pub struct Amqp {
    url: String,
    prefetch: u16,
    queues: QueueConfig,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
    state: Arc<Mutex<Option<State>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
    watcher: Arc<Mutex<Option<JoinHandle<()>>>>,
}

struct State {
    connection: Connection,
    channel: Channel,
    prefix_len: usize,
    incoming: Incoming,
    /// `(queue, exchange)` pairs to unbind on disconnect.
    bindings: Vec<(String, String)>,
    /// Consumer tags of the `disable_balancer` queues.
    balanced: Vec<String>,
    /// What to consume again after a reconnect.
    subscriptions: Vec<Subscription>,
    balanced_subs: Vec<BalancedSubscription>,
}

/// Where to connect.
#[derive(Clone)]
struct Target {
    url: String,
    /// Length of the topic prefix, `MOL` or `MOL-<namespace>`, which may contain dots itself.
    prefix_len: usize,
    node: String,
    prefetch: u16,
    queues: QueueConfig,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
}

impl Amqp {
    /// Creates a transporter for `url`, e.g. `amqp://guest:guest@localhost:5672`.
    /// With the `tls` feature `amqps://` URLs are accepted.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            prefetch: 1,
            queues: QueueConfig::default(),
            #[cfg(feature = "tls")]
            ca_file: None,
            state: Arc::default(),
            cluster: Arc::default(),
            watcher: Arc::default(),
        }
    }

    /// Trusts the PEM certificates in `path` in addition to the native roots (`amqps://` only).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

    /// Messages a node handles at once (JS `prefetch`, default 1; 0: no limit).
    #[must_use]
    pub fn prefetch(mut self, prefetch: u16) -> Self {
        self.prefetch = prefetch;
        self
    }

    /// Time to live of the messages in event queues (JS `eventTimeToLive`, default none).
    #[must_use]
    pub fn event_time_to_live(mut self, ttl: Duration) -> Self {
        self.queues.event_ttl_ms = millis(ttl);
        self
    }

    /// Time to live of the messages in heartbeat queues (JS `heartbeatTimeToLive`, default none).
    #[must_use]
    pub fn heartbeat_time_to_live(mut self, ttl: Duration) -> Self {
        self.queues.heartbeat_ttl_ms = millis(ttl);
        self
    }

    /// Idle queues expire after `after` (JS `autoDeleteQueues`, default 2 minutes);
    /// `None` keeps them (JS `false`).
    #[must_use]
    pub fn auto_delete_queues(mut self, after: Option<Duration>) -> Self {
        self.queues.expires_ms = after.map(|d| u32::try_from(d.as_millis()).unwrap_or(u32::MAX));
        self
    }

    fn target(&self, cluster: Option<&Cluster>) -> Target {
        let namespace = cluster.map(Cluster::namespace).unwrap_or_default();
        Target {
            url: self.url.clone(),
            prefix_len: if namespace.is_empty() {
                "MOL".len()
            } else {
                "MOL-".len() + namespace.len()
            },
            node: cluster.map(Cluster::node_id).unwrap_or_default(),
            prefetch: self.prefetch,
            queues: self.queues,
            #[cfg(feature = "tls")]
            ca_file: self.ca_file.clone(),
        }
    }

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Milliseconds of a time to live; zero is none, as JS ignores a falsy `eventTimeToLive`.
fn millis(ttl: Duration) -> Option<u32> {
    let ms = u32::try_from(ttl.as_millis()).unwrap_or(u32::MAX);
    (ms > 0).then_some(ms)
}

async fn open(target: &Target) -> Result<Connection> {
    let url = target.url.as_str();
    let props = ConnectionProperties::default();
    #[cfg(feature = "tls")]
    if let Some(path) = &target.ca_file {
        let pem = std::fs::read_to_string(path)
            .map_err(|e| Error::server(format!("AMQP: read {}: {e}", path.display())))?;
        let config = lapin::tcp::OwnedTLSConfig {
            cert_chain: Some(pem),
            ..Default::default()
        };
        let runtime = lapin::runtime::default_runtime().map_err(amqp_error)?;
        return Connection::connect_with_config(url, props, config, runtime)
            .await
            .map_err(amqp_error);
    }
    Connection::connect(url, props).await.map_err(amqp_error)
}

impl Transporter for Amqp {
    fn attach(&self, cluster: Cluster) {
        *self.cluster.lock().unwrap_or_else(|e| e.into_inner()) = Some(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let cluster = self.cluster.clone();
        let watcher = self.watcher.clone();
        let current = cluster.lock().unwrap_or_else(|e| e.into_inner()).clone();
        let target = self.target(current.as_ref());
        Box::pin(async move {
            let state = establish(&target, subscriptions, Vec::new(), incoming).await?;
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(state);
            // lapin never reconnects: watch the connection and rebuild it, as JS does.
            let task = tokio::spawn(watch(target, slot, cluster));
            *watcher.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
            Ok(())
        })
    }

    fn balances(&self) -> bool {
        true
    }

    /// One acknowledged consumer per queue, as the JS `subscribeBalancedRequest` /
    /// `subscribeBalancedEvent`. Balanced packets are published straight to these queues.
    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let queues = self.queues;
        let current = self.state().as_mut().map(|s| {
            let old = std::mem::take(&mut s.balanced);
            (s.channel.clone(), s.incoming.clone(), old)
        });
        Box::pin(async move {
            let Some((channel, incoming, old)) = current else {
                return Ok(());
            };
            for tag in old {
                let _ = channel
                    .basic_cancel(tag.as_str().into(), Default::default())
                    .await;
            }
            let mut tags = Vec::with_capacity(subscriptions.len());
            for BalancedSubscription { topic, kind, .. } in subscriptions.clone() {
                declare_balanced_queue(&channel, &topic, kind, &queues).await?;
                tags.push(consume(&channel, &topic, kind, true, incoming.clone()).await?);
            }
            if let Some(state) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                state.balanced = tags;
                state.balanced_subs = subscriptions;
            }
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let sent = self
            .state()
            .as_ref()
            .map(|s| (s.channel.clone(), s.prefix_len));
        Box::pin(async move {
            let (channel, prefix_len) =
                sent.ok_or_else(|| Error::server("AMQP transporter is not connected"))?;
            let (exchange, key) = if targeted(&topic, prefix_len) {
                ("", topic.as_str())
            } else {
                (topic.as_str(), "")
            };
            channel
                .basic_publish(
                    exchange.into(),
                    key.into(),
                    BasicPublishOptions::default(),
                    &data,
                    BasicProperties::default(),
                )
                .await
                .map_err(amqp_error)?;
            Ok(())
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        if let Some(task) = self
            .watcher
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .take()
        {
            task.abort();
        }
        let state = self.state().take();
        Box::pin(async move {
            if let Some(state) = state {
                // Stop broadcasts reaching a dead node, as the JS transporter does.
                for (queue, exchange) in &state.bindings {
                    let _ = state
                        .channel
                        .queue_unbind(
                            queue.as_str().into(),
                            exchange.as_str().into(),
                            "".into(),
                            FieldTable::default(),
                        )
                        .await;
                }
                let _ = state.channel.close(200, "bye".into()).await;
                let _ = state.connection.close(200, "bye".into()).await;
            }
            Ok(())
        })
    }
}

/// Consumes `queue`, handing every message to `incoming`; returns the consumer tag.
async fn consume(
    channel: &Channel,
    queue: &str,
    kind: PacketType,
    ack: bool,
    incoming: Incoming,
) -> Result<String> {
    let options = BasicConsumeOptions {
        no_ack: !ack,
        ..Default::default()
    };
    let mut consumer = channel
        .basic_consume(queue.into(), "".into(), options, FieldTable::default())
        .await
        .map_err(amqp_error)?;
    let tag = consumer.tag().to_string();
    tokio::spawn(async move {
        while let Some(Ok(delivery)) = consumer.next().await {
            incoming(kind, &delivery.data);
            if ack {
                let _ = delivery.ack(BasicAckOptions::default()).await;
            }
        }
    });
    Ok(tag)
}

/// Opens the connection and consumes every queue.
async fn establish(
    target: &Target,
    subscriptions: Vec<Subscription>,
    balanced_subs: Vec<BalancedSubscription>,
    incoming: Incoming,
) -> Result<State> {
    let connection = open(target).await?;
    match consume_all(
        &connection,
        target,
        &subscriptions,
        &balanced_subs,
        &incoming,
    )
    .await
    {
        Ok((channel, bindings, balanced)) => Ok(State {
            connection,
            channel,
            prefix_len: target.prefix_len,
            incoming,
            bindings,
            balanced,
            subscriptions,
            balanced_subs,
        }),
        Err(err) => {
            // The consumers started so far must not keep a half built connection alive.
            let _ = connection.close(200, "bye".into()).await;
            Err(err)
        }
    }
}

type Consumed = (Channel, Vec<(String, String)>, Vec<String>);

async fn consume_all(
    connection: &Connection,
    target: &Target,
    subscriptions: &[Subscription],
    balanced_subs: &[BalancedSubscription],
    incoming: &Incoming,
) -> Result<Consumed> {
    let channel = connection.create_channel().await.map_err(amqp_error)?;
    channel
        .basic_qos(target.prefetch, BasicQosOptions::default())
        .await
        .map_err(amqp_error)?;
    let mut bindings = Vec::new();
    for Subscription { topic, kind } in subscriptions {
        let queue = if targeted(topic, target.prefix_len) {
            topic.clone()
        } else {
            // Own queue of a broadcast: the node id is the tail of the name.
            let queue = format!("{topic}.{}", target.node);
            bind_exchange(&channel, topic, &queue, *kind, &target.queues).await?;
            bindings.push((queue.clone(), topic.clone()));
            queue
        };
        declare_queue(&channel, &queue, *kind, &target.queues).await?;
        let ack = *kind == PacketType::Request;
        consume(&channel, &queue, *kind, ack, incoming.clone()).await?;
    }
    let mut balanced = Vec::with_capacity(balanced_subs.len());
    for BalancedSubscription { topic, kind, .. } in balanced_subs {
        declare_balanced_queue(&channel, topic, *kind, &target.queues).await?;
        balanced.push(consume(&channel, topic, *kind, true, incoming.clone()).await?);
    }
    Ok((channel, bindings, balanced))
}

/// Reports a closed connection or channel and rebuilds the connection, consumers included,
/// until it works. A broker closes the channel alone for a refused message, e.g. a too large one.
async fn watch(
    target: Target,
    slot: Arc<Mutex<Option<State>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
) {
    let lock = || slot.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        tokio::time::sleep(WATCH_INTERVAL).await;
        let broken = lock().as_ref().and_then(|s| {
            let connection = s.connection.status();
            match (connection.connected(), s.channel.status().connected()) {
                (true, true) => None,
                (true, false) => Some(("failedChannel", "AMQP channel closed")),
                _ if connection.errored() => Some(("failedConnection", "AMQP connection error")),
                _ => Some(("", "")),
            }
        });
        let Some((kind, reason)) = broken else {
            continue;
        };
        let cluster = cluster.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(cluster) = &cluster {
            cluster.connection_lost();
            if !kind.is_empty() {
                cluster.transporter_error_of(kind, &reason);
            }
        }
        loop {
            tokio::time::sleep(RECONNECT_DELAY).await;
            let Some((subs, balanced, incoming)) = lock().as_ref().map(|s| {
                (
                    s.subscriptions.clone(),
                    s.balanced_subs.clone(),
                    s.incoming.clone(),
                )
            }) else {
                return;
            };
            match establish(&target, subs, balanced, incoming).await {
                Ok(state) => {
                    let old = lock().replace(state);
                    if let Some(old) = old {
                        // A connection that is still up (channel lost) is closed with its consumers.
                        let _ = tokio::time::timeout(
                            DISCONNECT_WAIT,
                            old.connection.close(200, "bye".into()),
                        )
                        .await;
                    }
                    if let Some(cluster) = &cluster {
                        cluster.reconnected();
                    }
                    break;
                }
                Err(err) => {
                    tracing::warn!(%err, "AMQP reconnect failed");
                    if let Some(cluster) = &cluster {
                        cluster.transporter_error_of("failedConnection", &err);
                    }
                }
            }
        }
    }
}

fn amqp_error(err: impl fmt::Display) -> Error {
    Error::server(format!("AMQP: {err}"))
}
