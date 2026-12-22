//! AMQP 0-9-1 (RabbitMQ) transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! It is a crate of its own: add `moleculer-rs-transporter-amqp` next to `moleculer-rs`.

// Ported from moleculerjs/moleculer src/transporters/amqp.js

mod consumers;
mod open;
mod queues;

use std::{
    fmt,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    time::Duration,
};

use consumers::{consume, establish, watch};
use lapin::{
    BasicProperties, Channel, Connection, options::BasicPublishOptions, types::FieldTable,
};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter,
};
use queues::{QueueConfig, declare_balanced_queue, targeted};
use tokio::task::JoinHandle;

const DEFAULT_MAX_PACKET_SIZE: usize = 16 * 1024 * 1024;

/// AMQP transporter, wire-compatible with the Moleculer JS `AmqpTransporter`.
///
/// Targeted packets go to a queue named like the topic, broadcasts to a fanout exchange
/// with one queue per node. Requests are acknowledged.
///
/// The queues are declared with the JS defaults, so Moleculer JS and moleculer-rs nodes can
/// share them; `event_time_to_live`, `heartbeat_time_to_live` and `auto_delete_queues` change
/// the declare arguments, and must be set alike on every node.
pub struct Amqp {
    urls: Arc<Vec<String>>,
    attempt: Arc<AtomicUsize>,
    prefetch: u16,
    max_packet_size: usize,
    queues: QueueConfig,
    #[cfg(feature = "tls")]
    tls: open::TlsFiles,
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
    /// The URLs of a cluster, tried in turn by every connect attempt (JS `url` with `;`).
    urls: Arc<Vec<String>>,
    attempt: Arc<AtomicUsize>,
    /// Length of the topic prefix, `MOL` or `MOL-<namespace>`, which may contain dots itself.
    prefix_len: usize,
    node: String,
    prefetch: u16,
    max_packet_size: usize,
    queues: QueueConfig,
    #[cfg(feature = "tls")]
    tls: open::TlsFiles,
}

impl Target {
    /// The URL of this connect attempt.
    fn next_url(&self) -> &str {
        let at = self.attempt.fetch_add(1, Ordering::Relaxed) % self.urls.len();
        &self.urls[at]
    }
}

impl Amqp {
    /// Creates a transporter for `url`, e.g. `amqp://guest:guest@localhost:5672`. Several URLs
    /// of a cluster are separated by `;`: each connect attempt tries the next one.
    /// With the `tls` feature `amqps://` URLs are accepted.
    pub fn new(url: impl Into<String>) -> Self {
        let url = url.into();
        let mut urls: Vec<String> = url
            .split(';')
            .filter(|u| !u.is_empty())
            .map(str::to_owned)
            .collect();
        if urls.is_empty() {
            urls.push(url);
        }
        Self {
            urls: Arc::new(urls),
            attempt: Arc::default(),
            prefetch: 1,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            queues: QueueConfig::default(),
            #[cfg(feature = "tls")]
            tls: open::TlsFiles::default(),
            state: Arc::default(),
            cluster: Arc::default(),
            watcher: Arc::default(),
        }
    }

    /// Trusts the PEM certificates in `path` in addition to the native roots (`amqps://` only).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.ca = Some(path.into());
        self
    }

    /// PEM client certificate chain, leaf first (JS `socketOptions.cert`); needs
    /// [`tls_client_key`](Self::tls_client_key).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_cert(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.cert = Some(path.into());
        self
    }

    /// PEM PKCS#8 private key of the client certificate (JS `socketOptions.key`).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_key(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.key = Some(path.into());
        self
    }

    /// Messages a node handles at once (JS `prefetch`, default 1; 0: no limit).
    #[must_use]
    pub fn prefetch(mut self, prefetch: u16) -> Self {
        self.prefetch = prefetch;
        self
    }

    /// Largest incoming message to accept, in bytes (default 16 MiB, `0` means no limit). The
    /// client library has no such limit, so a larger message is read in full, then dropped
    /// (logged at warn) and acknowledged.
    #[must_use]
    pub fn max_packet_size(mut self, bytes: usize) -> Self {
        self.max_packet_size = bytes;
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
            urls: self.urls.clone(),
            attempt: self.attempt.clone(),
            prefix_len: if namespace.is_empty() {
                "MOL".len()
            } else {
                "MOL-".len() + namespace.len()
            },
            node: cluster.map(Cluster::node_id).unwrap_or_default(),
            prefetch: self.prefetch,
            max_packet_size: self.max_packet_size,
            queues: self.queues,
            #[cfg(feature = "tls")]
            tls: self.tls.clone(),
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
        let max = self.max_packet_size;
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
                tags.push(consume(&channel, &topic, kind, true, max, incoming.clone()).await?);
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

fn amqp_error(err: impl fmt::Display) -> Error {
    Error::server(format!("AMQP: {err}"))
}
