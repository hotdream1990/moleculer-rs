// Ported from moleculerjs/moleculer src/transit.js

mod balanced;
mod cluster;
mod events;
mod info;
mod load;
mod nodes;
mod ping;
mod remote;
mod streams;

use std::{
    collections::HashMap,
    future::Future,
    sync::{
        Arc, Mutex, MutexGuard, OnceLock,
        atomic::{AtomicBool, AtomicU16, AtomicU64, Ordering},
    },
    time::Duration,
};

use serde::Serialize;
use serde_json::json;
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
};

use crate::{
    BoxFuture, Error, Result, Serializer, ServiceBroker, Transporter,
    fxhash::FxHashMap,
    metrics::MetricRegistry,
    packets::{Header, PROTOCOL_VERSION, Packet, PacketType, ResponsePacket},
    transporter::{Incoming, Subscription},
};

pub use cluster::{Cluster, ClusterNode};
pub(crate) use info::{client as client_info, describe};
pub(crate) use remote::remote_handler;

/// Time given to other nodes to answer the first `DISCOVER`.
const DISCOVER_WAIT: Duration = Duration::from_millis(500);
/// Pause before the next try when the transporter does not connect, as Moleculer.
const RECONNECT_DELAY: Duration = Duration::from_secs(5);

struct Pending {
    node_id: Arc<str>,
    tx: oneshot::Sender<(ResponsePacket, Option<crate::Stream>)>,
}

/// Packet layer over a transporter: topics, pending requests and remote nodes.
pub(crate) struct Transit {
    tx: Arc<dyn Transporter>,
    serializer: Serializer,
    prefix: String,
    ver: Arc<str>,
    instance_id: Arc<str>,
    seq: AtomicU64,
    /// TCP transporter port, 0 when unset.
    port: AtomicU16,
    pending: Mutex<FxHashMap<Arc<str>, Pending>>,
    req_streams: Mutex<HashMap<Arc<str>, streams::Inbound<crate::packets::RequestPacket>>>,
    res_streams: Mutex<HashMap<Arc<str>, streams::Inbound<ResponsePacket>>>,
    nodes: Mutex<HashMap<Arc<str>, nodes::Node>>,
    pings: Mutex<HashMap<Arc<str>, oneshot::Sender<serde_json::Value>>>,
    load: load::Load,
    /// Set on connect when metrics are enabled.
    metrics: OnceLock<MetricRegistry>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    /// The transporter is connected; while it is not, requests, events and pings fail with
    /// BrokerDisconnectedError and other packets are dropped, as Moleculer's `prepublish`.
    connected: AtomicBool,
    /// The transporter connected at least once and was not disconnected since.
    opened: AtomicBool,
    /// Set by `stop` to end a connect that is still trying.
    interrupt: watch::Sender<bool>,
}

fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

fn spawn_logged(fut: impl Future<Output = Result<()>> + Send + 'static) {
    tokio::spawn(async move {
        if let Err(err) = fut.await {
            tracing::warn!(%err, "transit error");
        }
    });
}

impl Transit {
    pub fn new(
        tx: Arc<dyn Transporter>,
        serializer: Serializer,
        namespace: &str,
        instance_id: Arc<str>,
    ) -> Self {
        let prefix = match namespace {
            "" => "MOL".to_owned(),
            ns => format!("MOL-{ns}"),
        };
        Self {
            tx,
            serializer,
            prefix,
            ver: PROTOCOL_VERSION.into(),
            instance_id,
            seq: AtomicU64::new(1),
            port: AtomicU16::new(0),
            pending: Mutex::default(),
            req_streams: Mutex::default(),
            res_streams: Mutex::default(),
            nodes: Mutex::default(),
            pings: Mutex::default(),
            load: load::Load::default(),
            metrics: OnceLock::new(),
            tasks: Mutex::default(),
            connected: AtomicBool::new(false),
            opened: AtomicBool::new(false),
            interrupt: watch::channel(false).0,
        }
    }

    /// `MOL.REQ.node-1`; built by hand, as this runs for every packet.
    fn topic(&self, kind: PacketType, node_id: Option<&str>) -> String {
        let (cmd, node) = (kind.as_str(), node_id.unwrap_or_default());
        let mut topic = String::with_capacity(self.prefix.len() + cmd.len() + node.len() + 2);
        topic.push_str(&self.prefix);
        topic.push('.');
        topic.push_str(cmd);
        if let Some(node) = node_id {
            topic.push('.');
            topic.push_str(node);
        }
        topic
    }

    fn header(&self, broker: &ServiceBroker) -> Header {
        Header {
            ver: self.ver.clone(),
            sender: broker.node_id_arc(),
        }
    }

    async fn publish<T: Serialize>(
        &self,
        kind: PacketType,
        target: Option<&str>,
        packet: &T,
    ) -> Result<()> {
        self.send(kind, target, packet)?.await
    }

    /// Encodes now and returns the transporter send, so no packet is kept across an await.
    fn send<T: Serialize>(
        &self,
        kind: PacketType,
        target: Option<&str>,
        packet: &T,
    ) -> Result<BoxFuture<Result<()>>> {
        self.send_on(self.topic(kind, target), kind, packet)
    }

    /// [`send`](Self::send) to a given topic.
    fn send_on<T: Serialize>(
        &self,
        topic: String,
        kind: PacketType,
        packet: &T,
    ) -> Result<BoxFuture<Result<()>>> {
        if !self.connected.load(Ordering::Acquire) {
            return match kind {
                PacketType::Request | PacketType::Event | PacketType::Ping => {
                    Err(Error::broker_disconnected())
                }
                _ => Ok(Box::pin(async { Ok(()) })),
            };
        }
        let data = self.serializer.encode(packet)?;
        if let Some(registry) = self.metrics.get() {
            self.count_sent(registry, kind, data.len());
        }
        Ok(self.tx.publish(topic, data))
    }

    fn count_sent(&self, registry: &MetricRegistry, kind: PacketType, bytes: usize) {
        let m = &registry.core().transit;
        m.sent(kind, bytes);
        let size = |len: Option<usize>| len.map_or(0.0, |n| n as f64);
        match kind {
            // try_lock: never wait for a lock a caller may hold while publishing
            PacketType::Request => m
                .requests_active
                .set(size(self.pending.try_lock().ok().map(|p| p.len()))),
            PacketType::Response => {
                let streams = |n: Option<usize>, o: Option<usize>| size(n) + size(o);
                let req = self.req_streams.try_lock().ok().map(|s| s.len());
                let res = self.res_streams.try_lock().ok().map(|s| s.len());
                m.streams_active.set(streams(req, res));
            }
            _ => {}
        }
    }

    fn set_gauges(&self, connected: f64, ready: f64) {
        if let Some(registry) = self.metrics.get() {
            let m = &registry.core().transit;
            m.connected.set(connected);
            m.ready.set(ready);
        }
    }

    /// Known nodes and online nodes, this one included.
    pub fn node_counts(&self) -> (usize, usize) {
        let nodes = lock(&self.nodes);
        (
            nodes.len() + 1,
            nodes.values().filter(|n| n.available).count() + 1,
        )
    }

    /// Bumps the INFO sequence so other nodes re-read our services.
    pub fn services_changed(&self) {
        self.seq.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    pub async fn connect(&self, broker: &ServiceBroker) -> Result<()> {
        use PacketType::*;
        self.interrupt.send_replace(false);
        let node = broker.node_id();
        if let Some(registry) = broker.metrics() {
            let _ = self.metrics.set(registry.clone());
        }
        let subscriptions = [
            (Event, true),
            (Request, true),
            (Response, true),
            (Discover, false),
            (Discover, true),
            (Info, false),
            (Info, true),
            (Disconnect, false),
            (Heartbeat, false),
            (Ping, false),
            (Ping, true),
            (Pong, true),
        ]
        .into_iter()
        .map(|(kind, own)| Subscription {
            topic: self.topic(kind, own.then_some(node)),
            kind,
        })
        .collect();
        let weak = Arc::downgrade(&broker.0);
        let incoming: Incoming = Arc::new(move |kind, data| {
            if let Some(inner) = weak.upgrade() {
                ServiceBroker(inner).receive(kind, data);
            }
        });
        self.tx.attach(Cluster::new(broker));
        let retry = !broker.options().disable_reconnect;
        self.open(subscriptions, incoming, retry).await?;
        self.connected.store(true, Ordering::Release);
        self.set_gauges(1.0, 0.0);
        let discovery = self.tx.discovery();
        lock(&self.tasks).extend(load::spawn_timers(broker, discovery));
        if discovery {
            // The discoverer finds the nodes and their heartbeats; offline ones still go.
            lock(&self.tasks).push(nodes::spawn_cleaner(broker));
        } else {
            self.publish(Discover, None, &self.header(broker)).await?;
            tokio::time::sleep(DISCOVER_WAIT).await;
            broker.first_ping().await;
            lock(&self.tasks).push(nodes::spawn_timers(broker));
        }
        self.set_gauges(1.0, 1.0);
        let event = serde_json::json!({ "wasReconnect": false });
        broker.emit_internal("$transporter.connected", event).await;
        Ok(())
    }

    /// Connects the transporter. A failure is logged and tried again every 5 s, as Moleculer,
    /// until `stop` interrupts it; without `retry` the error ends the connect.
    async fn open(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
        retry: bool,
    ) -> Result<()> {
        let mut interrupt = self.interrupt.subscribe();
        loop {
            let attempt = self.tx.connect(subscriptions.clone(), incoming.clone());
            let err = tokio::select! {
                result = attempt => match result {
                    Ok(()) => {
                        self.opened.store(true, Ordering::Release);
                        return Ok(());
                    }
                    Err(err) => err,
                },
                () = interrupted(&mut interrupt) => return Err(connect_interrupted()),
            };
            tracing::warn!(%err, "connection to the transporter is failed");
            if !retry {
                return Err(err);
            }
            tokio::select! {
                () = tokio::time::sleep(RECONNECT_DELAY) => {}
                () = interrupted(&mut interrupt) => return Err(connect_interrupted()),
            }
            tracing::info!("reconnecting to the transporter");
        }
    }

    /// Ends a connect that is still trying; it fails with `CONNECT_INTERRUPTED`.
    pub fn interrupt_connect(&self) {
        self.interrupt.send_replace(true);
    }

    pub async fn disconnect(&self, broker: &ServiceBroker) -> Result<()> {
        for task in lock(&self.tasks).drain(..) {
            task.abort();
        }
        // Not being able to say goodbye must not keep the connection open.
        let header = self.header(broker);
        if let Err(err) = self.publish(PacketType::Disconnect, None, &header).await {
            tracing::warn!(%err, "unable to send DISCONNECT");
        }
        // A transporter that never connected has nothing to close.
        let closed = match self.opened.swap(false, Ordering::AcqRel) {
            true => self.tx.disconnect().await,
            false => Ok(()),
        };
        self.connected.store(false, Ordering::Release);
        self.set_gauges(0.0, 0.0);
        let event = serde_json::json!({ "graceFul": true });
        broker
            .emit_internal("$transporter.disconnected", event)
            .await;
        closed
    }
}

async fn interrupted(interrupt: &mut watch::Receiver<bool>) {
    // The sender lives in the transit, so waiting cannot fail.
    let _ = interrupt.wait_for(|stop| *stop).await;
}

fn connect_interrupted() -> Error {
    Error::new(
        "The broker was stopped while connecting to the transporter.",
        500,
        "CONNECT_INTERRUPTED",
    )
}

impl ServiceBroker {
    /// `$transit.error` for a packet that could not be handled, as Moleculer.
    fn transit_error(&self, err: &Error) {
        let error = json!({
            "name": err.name,
            "message": err.message,
            "code": err.code,
            "type": err.kind,
            "data": err.data,
        });
        let payload =
            json!({ "error": error, "module": "transit", "type": "failedProcessingPacket" });
        self.spawn_internal("$transit.error", payload);
    }

    /// Entry point of every received packet.
    fn receive(&self, kind: PacketType, data: &[u8]) {
        let Some(transit) = self.transit() else {
            return;
        };
        let packet = match Packet::decode(kind, data, transit.serializer) {
            Ok(packet) => packet,
            Err(err) => {
                tracing::warn!(?kind, %err, "invalid packet");
                return self.transit_error(&err);
            }
        };
        if let Some(registry) = transit.metrics.get() {
            registry.core().transit.received(kind, data.len());
        }
        let (ver, sender) = packet.header();
        if ver != PROTOCOL_VERSION && !self.options().disable_version_check {
            tracing::warn!(%sender, ver, "protocol version mismatch");
            let data = json!({ "nodeID": sender, "actual": PROTOCOL_VERSION, "received": ver });
            let mut err = Error::new(
                "Protocol version mismatch.",
                500,
                "PROTOCOL_VERSION_MISMATCH",
            );
            err.name = "ProtocolVersionMismatchError".into();
            err.data = Some(data);
            return self.transit_error(&err);
        }
        if **sender == *self.node_id() {
            match &packet {
                Packet::Info(p) if *p.instance_id != *transit.instance_id => {
                    // Moleculer's `broker.fatal` ends the process; this stops the broker, and
                    // `run` returns this error.
                    tracing::error!(%sender, "nodeID conflict, use unique node IDs; stopping");
                    let reason = format!("nodeID conflict: '{sender}' is used by another node");
                    *lock(&self.0.fatal) = Some(reason);
                    let broker = self.clone();
                    tokio::spawn(async move { broker.stop().await });
                    return;
                }
                Packet::Event(_) | Packet::Request(_) | Packet::Response(_) => {}
                _ => return,
            }
        }
        let broker = self.clone();
        match packet {
            Packet::Request(p) => {
                if let Some((p, stream)) = transit.request_stream(p) {
                    broker.handle_request(p, stream);
                }
            }
            Packet::Response(p) => transit.resolve(p),
            Packet::Event(p) => spawn_logged(broker.handle_event(p)),
            Packet::Discover(h) => {
                spawn_logged(async move { broker.send_info(Some(&h.sender)).await })
            }
            Packet::Info(p) => self.process_info(*p),
            Packet::Disconnect(h) => self.node_disconnected(&h.sender, false),
            Packet::Heartbeat(p) => self.heartbeat_received(&p.sender, p.cpu),
            Packet::Ping(p) => spawn_logged(broker.send_pong(p)),
            Packet::Pong(p) => self.pong(&p),
        }
    }
}
