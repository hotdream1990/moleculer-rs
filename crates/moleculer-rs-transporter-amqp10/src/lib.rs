//! AMQP 1.0 transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `amqp10` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/amqp10.js

mod link;
mod open;

use std::{
    sync::{Arc, Mutex as StdMutex},
    time::Duration,
};

/// How often the connection is checked, and the wait between reconnect attempts.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);
const RECONNECT_DELAY: Duration = Duration::from_secs(5);

use fe2o3_amqp::Session;
use link::{Consumer, Links, amqp_error};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, PacketType, Result, Subscription,
    Transporter,
};
use tokio::{sync::Mutex, task::JoinHandle};

/// AMQP 1.0 transporter, wire-compatible with the Moleculer JS `Amqp10Transporter`.
///
/// Targeted packets go to a queue named like the topic, broadcasts to the address
/// `topic://<topic>`, one receiver per node. Requests are settled after they were handled.
/// With the `tls` feature `amqps://` and `amqp10s://` URLs connect over TLS.
pub struct Amqp10 {
    url: String,
    prefetch: u32,
    topic_prefix: String,
    event_ttl: Option<u32>,
    heartbeat_ttl: Option<u32>,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
    state: Arc<StdMutex<Option<State>>>,
    cluster: Arc<StdMutex<Option<Cluster>>>,
    watcher: Arc<StdMutex<Option<JoinHandle<()>>>>,
}

struct State {
    links: Arc<Links>,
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
    prefix: String,
    prefetch: u32,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
}

impl Amqp10 {
    /// Creates a transporter for `url`, e.g. `amqp10://guest:guest@localhost:5672`
    /// (`amqp://` works too). With the `tls` feature use `amqps://` or `amqp10s://`.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            prefetch: 1,
            topic_prefix: "topic://".into(),
            event_ttl: None,
            heartbeat_ttl: None,
            #[cfg(feature = "tls")]
            ca_file: None,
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
        self.ca_file = Some(path.into());
        self
    }

    fn target(&self) -> Target {
        Target {
            url: self.url.clone(),
            prefix: self.topic_prefix.clone(),
            prefetch: self.prefetch,
            #[cfg(feature = "tls")]
            ca_file: self.ca_file.clone(),
        }
    }

    fn state(&self) -> std::sync::MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

fn millis(ttl: Duration) -> u32 {
    u32::try_from(ttl.as_millis()).unwrap_or(u32::MAX)
}

/// Topics are `PREFIX.CMD` (broadcast) or `PREFIX.CMD.rest` (targeted or balanced).
fn targeted(topic: &str) -> bool {
    topic.splitn(3, '.').count() == 3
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
        let target = self.target();
        Box::pin(async move {
            let current = cluster.lock().unwrap_or_else(|e| e.into_inner()).clone();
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
        let links = self.state().as_ref().map(|s| s.links.clone());
        let ttl = match topic.split('.').nth(1) {
            Some("EVENT" | "EVENTB") => self.event_ttl,
            Some("HEARTBEAT") => self.heartbeat_ttl,
            _ => None,
        };
        let address = if targeted(&topic) {
            topic
        } else {
            format!("{}{topic}", self.topic_prefix)
        };
        Box::pin(async move {
            let links =
                links.ok_or_else(|| Error::server("AMQP 1.0 transporter is not connected"))?;
            links.send(address, data, ttl).await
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
    // The node id is the tail of the REQ topic.
    let node = subscriptions
        .iter()
        .find(|s| s.kind == PacketType::Request)
        .and_then(|s| s.topic.splitn(3, '.').nth(2))
        .unwrap_or_default()
        .to_owned();
    let mut connection = open::open(
        &target.url,
        format!("moleculer-{node}"),
        #[cfg(feature = "tls")]
        target.ca_file.as_deref(),
    )
    .await?;
    let session = Session::begin(&mut connection).await.map_err(amqp_error)?;
    let links = Arc::new(Links::new(Arc::new(Mutex::new(session)), node, cluster));
    let mut consumers = Vec::with_capacity(subscriptions.len());
    for Subscription { topic, kind } in subscriptions.clone() {
        let ack = kind == PacketType::Request;
        let (address, credit) = if targeted(&topic) {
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
        let Some(connection) = lock().as_ref().map(|s| s.connection.clone()) else {
            continue;
        };
        if !connection.lock().await.is_closed() {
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
                    *lock() = Some(state);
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
