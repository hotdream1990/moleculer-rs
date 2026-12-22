//! AMQP 1.0 transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! It is a crate of its own: add `moleculer-rs-transporter-amqp10` next to `moleculer-rs`.

// Ported from moleculerjs/moleculer src/transporters/amqp10.js

mod link;
mod open;

use std::{
    sync::{Arc, Mutex as StdMutex, atomic::Ordering},
    time::Duration,
};

/// How often the connection is checked, and the wait between reconnect attempts.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);
const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const CLOSE_WAIT: Duration = Duration::from_secs(2);

use fe2o3_amqp::Session;
use link::{Consumer, Links, amqp_error};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, PacketType, Result, Subscription,
    Transporter,
};
use tokio::{sync::Mutex, task::JoinHandle};

const DEFAULT_MAX_PACKET_SIZE: u64 = 16 * 1024 * 1024;

/// AMQP 1.0 transporter, wire-compatible with the Moleculer JS `Amqp10Transporter`.
///
/// Targeted packets go to a queue named like the topic, broadcasts to the address
/// `topic://<topic>`, one receiver per node. Requests are settled after they were handled.
/// With the `tls` feature `amqps://` and `amqp10s://` URLs connect over TLS.
pub struct Amqp10 {
    url: String,
    prefetch: u32,
    max_packet_size: u64,
    topic_prefix: String,
    event_ttl: Option<u32>,
    heartbeat_ttl: Option<u32>,
    #[cfg(feature = "tls")]
    tls: open::TlsFiles,
    state: Arc<StdMutex<Option<State>>>,
    cluster: Arc<StdMutex<Option<Cluster>>>,
    watcher: Arc<StdMutex<Option<JoinHandle<()>>>>,
}

struct State {
    links: Arc<Links>,
    prefix_len: usize,
    connection: Arc<Mutex<fe2o3_amqp::connection::ConnectionHandle<()>>>,
    incoming: Incoming,
    consumers: Vec<Consumer>,
    /// Receivers of the `disable_balancer` queues.
    balanced: Vec<Consumer>,
    /// What to consume again after a reconnect.
    subscriptions: Vec<Subscription>,
    balanced_subs: Vec<BalancedSubscription>,
}

/// Where and how to connect.
#[derive(Clone)]
struct Target {
    url: String,
    /// Length of the topic prefix, `MOL` or `MOL-<namespace>`, which may contain dots itself.
    prefix_len: usize,
    node: String,
    prefix: String,
    prefetch: u32,
    max_packet_size: u64,
    #[cfg(feature = "tls")]
    tls: open::TlsFiles,
}

impl Amqp10 {
    /// Creates a transporter for `url`, e.g. `amqp10://guest:guest@localhost:5672`
    /// (`amqp://` works too). With the `tls` feature use `amqps://` or `amqp10s://`.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            prefetch: 1,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            topic_prefix: "topic://".into(),
            event_ttl: None,
            heartbeat_ttl: None,
            #[cfg(feature = "tls")]
            tls: open::TlsFiles::default(),
            state: Arc::default(),
            cluster: Arc::default(),
            watcher: Arc::default(),
        }
    }

    /// Requests a node handles at once (JS `prefetch`, default 1; 0: library default credit).
    #[must_use]
    pub fn prefetch(mut self, prefetch: u32) -> Self {
        self.prefetch = prefetch;
        self
    }

    /// Largest incoming message to accept, in bytes (default 16 MiB, `0` means no limit). The
    /// receivers advertise it and the client library detaches a link that gets a larger
    /// message; the dropped message is logged at warn and the connection is rebuilt.
    #[must_use]
    pub fn max_packet_size(mut self, bytes: u64) -> Self {
        self.max_packet_size = bytes;
        self
    }

    /// Prefix of the addresses of broadcast topics (JS `topicPrefix`, default `topic://`).
    #[must_use]
    pub fn topic_prefix(mut self, prefix: impl Into<String>) -> Self {
        self.topic_prefix = prefix.into();
        self
    }

    /// Time to live of event messages (JS `eventTimeToLive`).
    #[must_use]
    pub fn event_time_to_live(mut self, ttl: Duration) -> Self {
        self.event_ttl = Some(millis(ttl));
        self
    }

    /// Time to live of heartbeat messages (JS `heartbeatTimeToLive`).
    #[must_use]
    pub fn heartbeat_time_to_live(mut self, ttl: Duration) -> Self {
        self.heartbeat_ttl = Some(millis(ttl));
        self
    }

    /// Trusts the PEM certificates in `path` instead of the native roots (TLS URLs only).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.ca = Some(path.into());
        self
    }

    /// PEM client certificate for TLS URLs (JS `connectionOptions.cert`); needs
    /// [`tls_client_key`](Self::tls_client_key).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_cert(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.cert = Some(path.into());
        self
    }

    /// PEM private key of the client certificate (JS `connectionOptions.key`).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_key(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.key = Some(path.into());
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
            prefix: self.topic_prefix.clone(),
            prefetch: self.prefetch,
            max_packet_size: self.max_packet_size,
            #[cfg(feature = "tls")]
            tls: self.tls.clone(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn millis(ttl: Duration) -> u32 {
    u32::try_from(ttl.as_millis()).unwrap_or(u32::MAX)
}

/// Topics are `PREFIX.CMD` (broadcast) or `PREFIX.CMD.rest` (targeted or balanced); the prefix
/// is `prefix_len` long and holds a dot when the namespace does.
fn targeted(topic: &str, prefix_len: usize) -> bool {
    topic
        .get(prefix_len + 1..)
        .is_some_and(|rest| rest.contains('.'))
}

impl Transporter for Amqp10 {
    fn balances(&self) -> bool {
        true
    }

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
            let state = match establish(
                &target,
                subscriptions,
                Vec::new(),
                incoming,
                current.clone(),
            )
            .await
            {
                Ok(state) => state,
                Err(err) => {
                    if let Some(cluster) = &current {
                        cluster.transporter_error_of("failedDisconnection", &err);
                    }
                    return Err(err);
                }
            };
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(state);
            // fe2o3 never reconnects: watch the connection and rebuild it, as rhea does in JS.
            let task = tokio::spawn(watch(target, slot, cluster));
            *watcher.lock().unwrap_or_else(|e| e.into_inner()) = Some(task);
            Ok(())
        })
    }

    /// One settling receiver per queue, as the JS `subscribeBalancedRequest` /
    /// `subscribeBalancedEvent`. Balanced packets are published straight to these queues.
    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let prefetch = self.prefetch;
        let current = self.state().as_mut().map(|s| {
            (
                s.links.clone(),
                s.incoming.clone(),
                std::mem::take(&mut s.balanced),
            )
        });
        Box::pin(async move {
            let Some((links, incoming, old)) = current else {
                return Ok(());
            };
            for consumer in old {
                consumer.stop().await;
            }
            let mut consumers = Vec::with_capacity(subscriptions.len());
            for BalancedSubscription { topic, kind, .. } in subscriptions.clone() {
                let credit = if kind == PacketType::Request {
                    prefetch
                } else {
                    0
                };
                consumers.push(
                    links
                        .consume(topic, kind, true, credit, incoming.clone())
                        .await?,
                );
            }
            if let Some(state) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                state.balanced = consumers;
                state.balanced_subs = subscriptions;
            }
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let sent = self
            .state()
            .as_ref()
            .map(|s| (s.links.clone(), s.prefix_len));
        let (event_ttl, heartbeat_ttl, prefix) =
            (self.event_ttl, self.heartbeat_ttl, &self.topic_prefix);
        let Some((links, prefix_len)) = sent else {
            return Box::pin(async { Err(Error::server("AMQP 1.0 transporter is not connected")) });
        };
        let command = topic
            .get(prefix_len + 1..)
            .and_then(|rest| rest.split('.').next());
        let ttl = match command {
            Some("EVENT" | "EVENTB") => event_ttl,
            Some("HEARTBEAT") => heartbeat_ttl,
            _ => None,
        };
        let address = if targeted(&topic, prefix_len) {
            topic
        } else {
            format!("{prefix}{topic}")
        };
        Box::pin(async move { links.send(address, data, ttl).await })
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
                for consumer in state.consumers.into_iter().chain(state.balanced) {
                    consumer.stop().await;
                }
                state.links.close_senders().await;
                let _ = state.links.session.lock().await.end().await;
                let _ = state.connection.lock().await.close().await;
            }
            Ok(())
        })
    }
}

/// Opens the connection and receives from every address.
async fn establish(
    target: &Target,
    subscriptions: Vec<Subscription>,
    balanced_subs: Vec<BalancedSubscription>,
    incoming: Incoming,
    cluster: Option<Cluster>,
) -> Result<State> {
    let mut connection = open::open(
        &target.url,
        format!("moleculer-{}", target.node),
        #[cfg(feature = "tls")]
        &target.tls,
    )
    .await?;
    let session = Session::begin(&mut connection).await.map_err(amqp_error)?;
    let links = Arc::new(Links::new(
        Arc::new(Mutex::new(session)),
        target.node.clone(),
        cluster,
        target.max_packet_size,
    ));
    let mut consumers = Vec::with_capacity(subscriptions.len());
    for Subscription { topic, kind } in subscriptions.clone() {
        let ack = kind == PacketType::Request;
        let (address, credit) = if targeted(&topic, target.prefix_len) {
            (topic, target.prefetch)
        } else {
            (format!("{}{topic}", target.prefix), 0)
        };
        consumers.push(
            links
                .consume(address, kind, ack, credit, incoming.clone())
                .await?,
        );
    }
    let mut balanced = Vec::with_capacity(balanced_subs.len());
    for BalancedSubscription { topic, kind, .. } in balanced_subs.clone() {
        let credit = if kind == PacketType::Request {
            target.prefetch
        } else {
            0
        };
        balanced.push(
            links
                .consume(topic, kind, true, credit, incoming.clone())
                .await?,
        );
    }
    Ok(State {
        links,
        prefix_len: target.prefix_len,
        connection: Arc::new(Mutex::new(connection)),
        incoming,
        consumers,
        balanced,
        subscriptions,
        balanced_subs,
    })
}

/// Reports a closed connection and rebuilds it, receivers included, until it works.
async fn watch(
    target: Target,
    slot: Arc<StdMutex<Option<State>>>,
    cluster: Arc<StdMutex<Option<Cluster>>>,
) {
    let lock = || slot.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        tokio::time::sleep(WATCH_INTERVAL).await;
        let Some((connection, broken)) = lock()
            .as_ref()
            .map(|s| (s.connection.clone(), s.links.broken.clone()))
        else {
            continue;
        };
        if !broken.load(Ordering::Acquire) && !connection.lock().await.is_closed() {
            continue;
        }
        let cluster = cluster.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(cluster) = &cluster {
            cluster.connection_lost();
            cluster.transporter_error_of("failedDisconnection", &"AMQP 1.0 connection closed");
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
            match establish(&target, subs, balanced, incoming, cluster.clone()).await {
                Ok(state) => {
                    let old = lock().replace(state);
                    if let Some(old) = old {
                        // Still open when only a link broke; its receivers stop as `old` drops.
                        let mut connection = old.connection.lock().await;
                        let _ = tokio::time::timeout(CLOSE_WAIT, connection.close()).await;
                    }
                    if let Some(cluster) = &cluster {
                        cluster.reconnected();
                    }
                    break;
                }
                Err(err) => {
                    tracing::warn!(%err, "AMQP 1.0 reconnect failed");
                    if let Some(cluster) = &cluster {
                        cluster.transporter_error_of("failedDisconnection", &err);
                    }
                }
            }
        }
    }
}
