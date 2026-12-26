// Ported from moleculerjs/moleculer src/registry/node-catalog.js (the parts transporters use)

use std::{
    sync::{Arc, Weak, atomic::Ordering},
    time::{Duration, Instant},
};

use serde_json::{Map, Value};

use super::{
    lock,
    nodes::{Node, make_room},
};
use crate::{
    Result, ServiceBroker,
    broker::Inner,
    packets::{InfoPacket, PacketType},
};

/// How often [`Cluster::until_connected`] looks.
const CONNECTED_CHECK: Duration = Duration::from_millis(20);

/// A node of the cluster, as the transporter sees it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ClusterNode {
    /// Node ID.
    pub id: Arc<str>,
    /// INFO sequence.
    pub seq: u64,
    /// CPU usage.
    pub cpu: f64,
    /// CPU sequence.
    pub cpu_seq: u64,
    /// Whether the node is connected.
    pub available: bool,
    /// Whether this is the local node.
    pub local: bool,
    /// Host name.
    pub hostname: String,
    /// IP addresses.
    pub ip_list: Vec<String>,
    /// TCP transporter port.
    pub port: Option<u16>,
    /// Address the node was last seen from.
    pub udp_address: Option<String>,
}

/// Handle on the node table for transporters that discover nodes themselves.
/// Holds the broker weakly: calls do nothing once it is dropped.
///
/// # For transporter authors
///
/// This handle is for code that writes a transporter or a discoverer, not for services. Every
/// method is part of the stable API from 1.0 on. The methods fall into four groups:
///
/// - **Connection**: [`connection_lost`](Self::connection_lost),
///   [`reconnected`](Self::reconnected), [`until_connected`](Self::until_connected),
///   [`transporter_error`](Self::transporter_error),
///   [`transporter_error_of`](Self::transporter_error_of).
/// - **Reading the table**: [`node_id`](Self::node_id), [`namespace`](Self::namespace),
///   [`nodes`](Self::nodes), [`node`](Self::node), [`node_info`](Self::node_info),
///   [`local_info`](Self::local_info), [`heartbeat_times`](Self::heartbeat_times).
/// - **Feeding the table** (any discovery): [`process_info`](Self::process_info),
///   [`disconnected`](Self::disconnected),
///   [`disconnected_unexpectedly`](Self::disconnected_unexpectedly),
///   [`heartbeat`](Self::heartbeat), [`beat`](Self::beat) (Redis and etcd discoverers).
/// - **TCP gossip**, which the `Tcp` transporter uses: [`add_offline_node`](Self::add_offline_node),
///   [`update_address`](Self::update_address), [`set_udp_address`](Self::set_udp_address),
///   [`set_seq`](Self::set_seq), [`set_local_port`](Self::set_local_port),
///   [`encode`](Self::encode), [`decode`](Self::decode). A transporter with another kind of
///   discovery does not need them.
#[derive(Clone)]
pub struct Cluster(Weak<Inner>);

impl Cluster {
    pub(super) fn new(broker: &ServiceBroker) -> Self {
        Self(Arc::downgrade(&broker.0))
    }

    fn broker(&self) -> Option<ServiceBroker> {
        self.0.upgrade().map(ServiceBroker)
    }

    /// Runs `f` on a remote node of the table.
    fn with_node<R>(&self, id: &str, f: impl FnOnce(&mut Node) -> R) -> Option<R> {
        let broker = self.broker()?;
        let mut nodes = lock(&broker.transit()?.nodes);
        nodes.get_mut(id).map(f)
    }

    /// The transporter lost its connection: requests, events and pings fail with
    /// BrokerDisconnectedError until [`reconnected`](Self::reconnected).
    pub fn connection_lost(&self) {
        let Some(broker) = self.broker() else { return };
        if let Some(transit) = broker.transit() {
            transit.connected.store(false, Ordering::Release);
            transit.set_gauges(0.0, 0.0);
            tracing::warn!("transporter disconnected");
        }
    }

    /// The transporter is connected again, as Moleculer's `afterConnect(true)`: this node's INFO
    /// goes out, all nodes are asked for theirs, then `$transporter.connected` is emitted with
    /// `wasReconnect: true`.
    pub fn reconnected(&self) {
        let Some(broker) = self.broker() else { return };
        tokio::spawn(async move {
            let Some(transit) = broker.transit() else {
                return;
            };
            transit.connected.store(true, Ordering::Release);
            transit.set_gauges(1.0, 0.0);
            tracing::info!("transporter reconnected");
            if !transit.tx.discovery() {
                if let Err(err) = broker.send_info(None).await {
                    tracing::warn!(%err, "unable to send INFO after reconnecting");
                }
                let discover = transit.header(&broker);
                if let Err(err) = transit.publish(PacketType::Discover, None, &discover).await {
                    tracing::warn!(%err, "unable to send DISCOVER after reconnecting");
                }
                tokio::time::sleep(super::DISCOVER_WAIT).await;
            }
            transit.set_gauges(1.0, 1.0);
            let event = serde_json::json!({ "wasReconnect": true });
            broker.emit_internal("$transporter.connected", event).await;
        });
    }

    /// Waits until the broker sends again: after the first connect returned, or after
    /// [`reconnected`](Self::reconnected). An answer before that is dropped, and a call of a
    /// handler fails, so a transporter whose messages wait on the message broker takes none until
    /// then.
    pub async fn until_connected(&self) {
        while self.broker().is_some_and(|broker| {
            broker
                .transit()
                .is_some_and(|t| !t.connected.load(Ordering::Acquire))
        }) {
            tokio::time::sleep(CONNECTED_CHECK).await;
        }
    }

    /// The transporter failed: `$transporter.error` goes to the local handlers, with type
    /// `clientError` as the JS NATS and MQTT transporters send it.
    pub fn transporter_error(&self, err: &dyn std::fmt::Display) {
        self.transporter_error_of("clientError", err);
    }

    /// [`transporter_error`](Self::transporter_error) with the JS error `type` of the
    /// failure, e.g. `failedConnection`, `failedChannel` or `failedDisconnection`.
    pub fn transporter_error_of(&self, kind: &str, err: &dyn std::fmt::Display) {
        let Some(broker) = self.broker() else { return };
        let error = serde_json::json!({ "name": "Error", "message": err.to_string() });
        let payload = serde_json::json!({ "error": error, "module": "transporter", "type": kind });
        broker.spawn_internal("$transporter.error", payload);
    }

    /// Local node ID.
    pub fn node_id(&self) -> String {
        self.broker()
            .map(|b| b.node_id().to_owned())
            .unwrap_or_default()
    }

    /// Namespace of the broker.
    pub fn namespace(&self) -> String {
        self.broker()
            .map(|b| b.options().namespace.clone())
            .unwrap_or_default()
    }

    /// All known nodes, the local one first.
    pub fn nodes(&self) -> Vec<ClusterNode> {
        let Some(broker) = self.broker() else {
            return Vec::new();
        };
        let Some(transit) = broker.transit() else {
            return Vec::new();
        };
        let port = transit.port.load(Ordering::Relaxed);
        let (cpu, cpu_seq) = *lock(&transit.load.cpu);
        let mut list = vec![ClusterNode {
            id: broker.node_id_arc(),
            seq: transit.seq.load(Ordering::Relaxed),
            cpu: cpu.unwrap_or_default(),
            cpu_seq,
            available: true,
            local: true,
            hostname: gethostname::gethostname().to_string_lossy().into_owned(),
            ip_list: super::info::local_ips().to_vec(),
            port: (port != 0).then_some(port),
            udp_address: None,
        }];
        let remote = lock(&transit.nodes);
        list.extend(remote.iter().map(|(id, n)| remote_node(id, n)));
        list
    }

    /// One node of the table. A remote node is read from the table directly, not by listing
    /// all of them: a UDP datagram or a hello asks for one.
    pub fn node(&self, id: &str) -> Option<ClusterNode> {
        let broker = self.broker()?;
        if id == broker.node_id() {
            return self.nodes().into_iter().next();
        }
        let transit = broker.transit()?;
        let remote = lock(&transit.nodes);
        remote.get_key_value(id).map(|(id, n)| remote_node(id, n))
    }

    /// Registers a node that is known by address only. Does nothing if it exists.
    pub fn add_offline_node(&self, id: &str, address: &str, port: u16) {
        let Some(broker) = self.broker() else { return };
        let Some(transit) = broker.transit() else {
            return;
        };
        let mut nodes = lock(&transit.nodes);
        if nodes.contains_key(id) || !make_room(&mut nodes, broker.options().max_nodes) {
            return;
        }
        let mut node = Node::new();
        node.hostname = address.to_owned();
        node.ip_list = vec![address.to_owned()];
        node.port = Some(port);
        node.offline_since = Some(Instant::now());
        nodes.insert(id.into(), node);
    }

    /// Sets host name and port, and puts the address first in the IP list.
    pub fn update_address(&self, id: &str, address: &str, port: u16) {
        self.with_node(id, |node| {
            node.port = Some(port);
            node.hostname = address.to_owned();
            if !node.ip_list.iter().any(|ip| ip == address) {
                node.ip_list.insert(0, address.to_owned());
            }
        });
    }

    /// Remembers the address a node was last seen from.
    pub fn set_udp_address(&self, id: &str, address: &str) {
        self.with_node(id, |node| node.udp_address = Some(address.to_owned()));
    }

    /// The broker's heartbeat interval and timeout.
    pub fn heartbeat_times(&self) -> (Duration, Duration) {
        match self.broker() {
            Some(b) => (
                b.options().heartbeat_interval,
                b.options().heartbeat_timeout,
            ),
            None => (Duration::from_secs(10), Duration::from_secs(30)),
        }
    }

    /// INFO of a node, the local one included.
    pub fn node_info(&self, id: &str) -> Option<Value> {
        let broker = self.broker()?;
        if id == broker.node_id() {
            return Some(self.local_info());
        }
        self.with_node(id, |node| node.raw_info.clone())?
    }

    /// INFO of the local node, with its TCP port.
    pub fn local_info(&self) -> Value {
        let Some(broker) = self.broker() else {
            return Value::Null;
        };
        let Some(transit) = broker.transit() else {
            return Value::Null;
        };
        serde_json::to_value(broker.local_info(transit)).unwrap_or_default()
    }

    /// Processes the INFO of node `id`, as if it had arrived in an `INFO` packet.
    pub fn process_info(&self, id: &str, mut info: Value) {
        let Some(broker) = self.broker() else { return };
        let Some(transit) = broker.transit() else {
            return;
        };
        if id == broker.node_id() {
            return;
        }
        let Some(fields) = info.as_object_mut() else {
            return;
        };
        fields.insert("ver".into(), (&*transit.ver).into());
        fields.insert("sender".into(), id.into());
        match serde_json::from_value::<InfoPacket>(info.clone()) {
            Ok(packet) => broker.process_info(packet),
            Err(err) => return tracing::warn!(node = id, %err, "invalid node info"),
        }
        if let Some(node) = lock(&transit.nodes).get_mut(id) {
            node.raw_info = Some(info);
        }
    }

    /// Marks a node as disconnected.
    pub fn disconnected(&self, id: &str) {
        if let Some(broker) = self.broker() {
            broker.node_disconnected(id, false);
        }
    }

    /// Marks a node as disconnected because its heartbeat is gone: `$node.disconnected` says
    /// `unexpected`, as for the Redis and etcd discoverers of Moleculer.
    pub fn disconnected_unexpectedly(&self, id: &str) {
        if let Some(broker) = self.broker() {
            broker.node_disconnected(id, true);
        }
    }

    /// Sets the INFO sequence of a node.
    pub fn set_seq(&self, id: &str, seq: u64) {
        let Some(broker) = self.broker() else { return };
        if id == broker.node_id() {
            if let Some(transit) = broker.transit() {
                transit.seq.store(seq, Ordering::Relaxed);
            }
        } else {
            self.with_node(id, |node| node.seq = seq);
        }
    }

    /// Updates the CPU usage of a connected node.
    pub fn heartbeat(&self, id: &str, cpu: f64, cpu_seq: u64) {
        self.with_node(id, |node| {
            if node.available {
                node.cpu = Some(cpu);
                node.cpu_seq = cpu_seq.max(1);
                node.last_heartbeat = Instant::now();
            }
        });
    }

    /// A heartbeat a discoverer found for node `id`, as Moleculer's `heartbeatReceived`.
    /// Returns `true` when the node's INFO must be read again: the node is unknown or
    /// offline, its services changed (`seq`) or it restarted (`instance`, a prefix of its
    /// instance ID). Otherwise records the heartbeat, with `cpu` when known.
    pub fn beat(&self, id: &str, instance: &str, seq: u64, cpu: Option<f64>) -> bool {
        let fresh = self.with_node(id, |node| {
            let same = node.available && node.seq == seq && node.instance_id.starts_with(instance);
            if same {
                node.cpu = cpu.or(node.cpu);
                node.cpu_seq += 1;
                node.last_heartbeat = Instant::now();
            }
            same
        });
        fresh != Some(true)
    }

    /// Sets the TCP port of the local node.
    pub fn set_local_port(&self, port: u16) {
        if let Some(transit) = self.broker().as_ref().and_then(ServiceBroker::transit) {
            transit.port.store(port, Ordering::Relaxed);
        }
    }

    /// Serializes a gossip payload, adding `ver` and `sender`.
    pub fn encode(&self, mut payload: Map<String, Value>) -> Result<Vec<u8>> {
        let Some(broker) = self.broker() else {
            return Err(crate::Error::server("Broker is stopped"));
        };
        let Some(transit) = broker.transit() else {
            return Err(crate::Error::server("Broker has no transporter"));
        };
        payload.insert("ver".into(), (&*transit.ver).into());
        payload.insert("sender".into(), broker.node_id().into());
        transit.serializer.encode(&payload)
    }

    /// Deserializes a gossip payload.
    pub fn decode(&self, data: &[u8]) -> Result<Map<String, Value>> {
        let Some(transit) = self
            .broker()
            .as_ref()
            .and_then(ServiceBroker::transit)
            .map(|t| t.serializer)
        else {
            return Err(crate::Error::server("Broker is stopped"));
        };
        transit.decode(data)
    }
}

fn remote_node(id: &Arc<str>, n: &Node) -> ClusterNode {
    ClusterNode {
        id: id.clone(),
        seq: n.seq,
        cpu: n.cpu.unwrap_or_default(),
        cpu_seq: n.cpu_seq,
        available: n.available,
        local: false,
        hostname: n.hostname.clone(),
        ip_list: n.ip_list.clone(),
        port: n.port,
        udp_address: n.udp_address.clone(),
    }
}
