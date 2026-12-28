// Ported from moleculerjs/moleculer src/registry/node-catalog.js, node.js and discoverers/base.js

use std::{
    collections::HashMap,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use serde_json::{Value, json};
use tokio::task::JoinHandle;

use super::{info::describe, lock, spawn_logged};
use crate::{
    Result, ServiceBroker,
    health::uptime_at,
    packets::{ClientInfo, HeartbeatPacket, InfoPacket, PacketType},
};

/// How often offline nodes are looked for.
const OFFLINE_CHECK: Duration = Duration::from_secs(60);

/// How many INFO packets that change a node's services are applied one after the other. A
/// node sends one per change, and a burst of changes sends only the last.
const INFO_BURST: f64 = 10.0;
/// After a burst, one more INFO of a node is applied per this time. Each one rebuilds the
/// catalog of the whole cluster; a faster node has only its newest INFO applied, later.
const INFO_REFILL: Duration = Duration::from_secs(1);

/// What to do with an INFO before it is applied.
pub(super) enum Admit {
    Apply,
    Drop(&'static str),
    /// Held back for this long: the node announces changes faster than the catalog may be rebuilt.
    Defer(Duration),
}

/// Forgets the longest offline node when the table holds `max` of them or more, so nodes that
/// left cannot grow it without end. False when none could go; zero is no limit.
pub(super) fn make_room(nodes: &mut HashMap<Arc<str>, Node>, max: usize) -> bool {
    if max == 0 || nodes.len() < max {
        return true;
    }
    let oldest = nodes
        .iter()
        .filter(|(_, n)| !n.available)
        .min_by_key(|(_, n)| n.offline_since)
        .map(|(id, _)| id.clone());
    oldest.is_some_and(|id| nodes.remove(&id).is_some())
}

/// A remote node.
pub(crate) struct Node {
    pub instance_id: String,
    pub seq: u64,
    pub available: bool,
    pub last_heartbeat: Instant,
    pub offline_since: Option<Instant>,
    pub cpu: Option<f64>,
    pub hostname: String,
    pub ip_list: Vec<String>,
    pub client: ClientInfo,
    /// The protocol version of its INFO.
    pub ver: Option<Arc<str>>,
    pub port: Option<u16>,
    pub udp_address: Option<String>,
    pub cpu_seq: u64,
    pub config: Value,
    pub metadata: Value,
    /// INFO as received, for gossip forwarding.
    pub raw_info: Option<Value>,
    /// How many more INFO packets that change this node's services are applied at once; it
    /// refills over time (see `INFO_REFILL`).
    pub info_allowance: f64,
    pub info_checked: Instant,
    /// The newest INFO held back because the node announced changes too fast; applied later.
    pub deferred: Option<InfoPacket>,
}

impl ServiceBroker {
    /// Checks an INFO against the limit of nodes and the node's own rate of changes, so a peer
    /// cannot make this node rebuild its catalog without end. Changes nothing when it drops.
    pub(super) fn admit_info(
        &self,
        nodes: &mut HashMap<Arc<str>, Node>,
        info: &InfoPacket,
    ) -> Admit {
        let joins = nodes.get(&info.sender).is_none_or(|n| !n.available);
        let max = self.options().max_nodes;
        if joins && max > 0 && nodes.values().filter(|n| n.available).count() >= max {
            return Admit::Drop("too many nodes");
        }
        let Some(node) = nodes.get_mut(&info.sender) else {
            // Available nodes are below the limit here, so an offline one can go.
            make_room(nodes, max);
            return Admit::Apply;
        };
        let changes = joins || info.seq.max(1) > node.seq || info.instance_id != node.instance_id;
        if !changes {
            return Admit::Apply;
        }
        let now = Instant::now();
        let earned = now
            .duration_since(node.info_checked)
            .div_duration_f64(INFO_REFILL);
        node.info_checked = now;
        node.info_allowance = (node.info_allowance + earned).min(INFO_BURST);
        if node.info_allowance >= 1.0 {
            node.info_allowance -= 1.0;
            return Admit::Apply;
        }
        Admit::Defer(INFO_REFILL.mul_f64(1.0 - node.info_allowance))
    }

    /// Applies the INFO held back for `sender` once its allowance has refilled, unless the node
    /// went away meanwhile (`node_disconnected` discards it). It may be of an offline node that
    /// came back.
    pub(super) fn apply_info_later(&self, sender: Arc<str>, wait: Duration) {
        let broker = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            let Some(transit) = broker.transit() else {
                return;
            };
            let info = lock(&transit.nodes)
                .get_mut(&sender)
                .and_then(|n| n.deferred.take());
            if let Some(info) = info {
                broker.process_info(info);
            }
        });
    }

    pub(super) fn heartbeat_received(&self, sender: &Arc<str>, cpu: Option<f64>) {
        let Some(transit) = self.transit() else {
            return;
        };
        let known = lock(&transit.nodes)
            .get_mut(sender)
            .filter(|n| n.available)
            .map(|node| {
                node.last_heartbeat = Instant::now();
                if cpu.is_some() {
                    node.cpu = cpu;
                }
            });
        if known.is_none() {
            let (broker, sender) = (self.clone(), sender.clone());
            spawn_logged(async move { broker.discover_node(&sender).await });
        }
    }

    async fn discover_node(&self, node_id: &str) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        transit
            .publish(PacketType::Discover, Some(node_id), &transit.header(self))
            .await
    }

    pub(super) fn node_disconnected(&self, node_id: &str, unexpected: bool) {
        let Some(transit) = self.transit() else {
            return;
        };
        let _catalog = lock(&transit.catalog);
        let was_available = lock(&transit.nodes)
            .get_mut(node_id)
            // An INFO held back from before it left must not bring it back.
            .and_then(|n| {
                n.deferred = None;
                n.available.then_some(n)
            })
            .map(|node| {
                node.available = false;
                node.seq += 1;
                node.offline_since = Some(Instant::now());
                node.to_value(node_id)
            });
        let Some(node) = was_available else {
            return;
        };
        let host = node["hostname"].as_str().unwrap_or_default();
        transit.forget_latency(host);
        self.registry().remove_node(node_id);
        transit.reject_pending(node_id);
        transit.close_streams(node_id);
        transit.cancel_pumps(node_id);
        let event = json!({ "node": node, "unexpected": unexpected });
        self.announce("$node.disconnected", event);
        self.announce("$services.changed", json!({ "localService": false }));
        if unexpected {
            tracing::warn!(node = node_id, "node disconnected unexpectedly");
        } else {
            tracing::info!(node = node_id, "node disconnected");
        }
    }

    async fn send_heartbeat(&self) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        self.update_cpu().await;
        let packet = HeartbeatPacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            cpu: lock(&transit.load.cpu).0,
        };
        transit.publish(PacketType::Heartbeat, None, &packet).await
    }

    fn check_nodes(&self) {
        let Some(transit) = self.transit() else {
            return;
        };
        if self.options().disable_heartbeat_checks {
            return;
        }
        let timeout = self.options().heartbeat_timeout;
        let expired: Vec<Arc<str>> = lock(&transit.nodes)
            .iter()
            .filter(|(_, n)| n.available && n.last_heartbeat.elapsed() > timeout)
            .map(|(id, _)| id.clone())
            .collect();
        for node_id in expired {
            self.node_disconnected(&node_id, true);
        }
    }

    /// Nodes as `$node.list` reports them.
    pub(crate) fn node_list(&self, only_available: bool, with_services: bool) -> Vec<Value> {
        let services = with_services.then(|| self.registry().services());
        let services_of = |id: &str| {
            let list = services.iter().flatten().filter(|s| &*s.node_id == id);
            list.cloned().map(describe).collect::<Vec<_>>()
        };
        let transit = self.transit();
        let mut list = vec![json!({
            "id": self.node_id(),
            "instanceID": transit.map_or("", |t| &t.instance_id),
            "available": true,
            "local": true,
            "lastHeartbeatTime": 0,
            "config": {},
            "client": super::info::client(),
            "protocolVersion": self.options().protocol_version.as_str(),
            "metadata": self.options().metadata,
            "ipList": super::info::local_ips(),
            "port": transit.map(|t| t.port.load(Ordering::Relaxed)).filter(|p| *p != 0),
            "hostname": gethostname::gethostname().to_string_lossy(),
            "udpAddress": null,
            "cpu": transit.and_then(|t| lock(&t.load.cpu).0),
            "cpuSeq": transit.map(|t| lock(&t.load.cpu).1),
            "seq": transit.map_or(1, |t| t.seq.load(Ordering::Relaxed)),
            "offlineSince": null,
        })];
        let Some(transit) = transit else { return list };
        for (id, node) in lock(&transit.nodes).iter() {
            if only_available && !node.available {
                continue;
            }
            list.push(node.to_value(id));
        }
        if with_services {
            for item in &mut list {
                let id = item["id"].as_str().unwrap_or_default().to_owned();
                item["services"] = json!(services_of(&id));
            }
        }
        list
    }

    /// Forgets the offline nodes whose last heartbeat is older than the cleaning timeout.
    fn remove_offline_nodes(&self) {
        let Some(transit) = self.transit() else {
            return;
        };
        let timeout = self.options().clean_offline_nodes_timeout;
        // Moleculer turns the timers off for the TCP transporter, which gossips about its
        // offline nodes and sets the port; they must stay known.
        if transit.port.load(Ordering::Relaxed) != 0 {
            return;
        }
        lock(&transit.nodes).retain(|id, n| {
            let expired = !n.available && n.last_heartbeat.elapsed() > timeout;
            if expired {
                tracing::warn!(node = %id, ?timeout, "removing the offline node from the registry: no heartbeat");
            }
            !expired
        });
    }
}

impl Node {
    /// The node as `$node.list` and the `$node.*` events show it.
    pub fn to_value(&self, id: &str) -> Value {
        // Both times are the process uptime in seconds, as in Moleculer.
        json!({
            "id": id,
            "instanceID": self.instance_id,
            "available": self.available,
            "local": false,
            "lastHeartbeatTime": uptime_at(self.last_heartbeat),
            "config": self.config,
            "client": self.client,
            "protocolVersion": self.ver,
            "metadata": self.metadata,
            "ipList": self.ip_list,
            "port": self.port,
            "hostname": self.hostname,
            "udpAddress": self.udp_address,
            "cpu": self.cpu,
            "cpuSeq": self.cpu_seq,
            "seq": self.seq,
            "offlineSince": self.offline_since.map(uptime_at),
        })
    }

    pub fn new() -> Self {
        Self {
            instance_id: String::new(),
            seq: 0,
            available: false,
            last_heartbeat: Instant::now(),
            offline_since: None,
            cpu: None,
            hostname: String::new(),
            ip_list: Vec::new(),
            client: ClientInfo::default(),
            ver: None,
            port: None,
            udp_address: None,
            cpu_seq: 0,
            config: json!({}),
            metadata: json!({}),
            raw_info: None,
            info_allowance: INFO_BURST,
            info_checked: Instant::now(),
            deferred: None,
        }
    }
}

/// Heartbeat sender and node expiry checks; ends when the broker is dropped. A zero interval
/// starts none of them, as in Moleculer.
pub(super) fn spawn_timers(broker: &ServiceBroker) -> JoinHandle<()> {
    let (period, timeout) = (
        broker.options().heartbeat_interval,
        broker.options().heartbeat_timeout,
    );
    if period.is_zero() {
        return tokio::spawn(async {});
    }
    let weak = Arc::downgrade(&broker.0);
    // ±500 ms as in Moleculer; less for sub-second intervals so beats stay near the interval.
    let interval = period.as_millis() as i64;
    let half = (interval / 2).min(500);
    let beat_ms = interval + fastrand::i64(-half..=half);
    let mut beat = tokio::time::interval(Duration::from_millis(beat_ms.max(1) as u64));
    let mut check = tokio::time::interval(timeout.max(Duration::from_millis(1)));
    let mut clean = tokio::time::interval(OFFLINE_CHECK);
    let (checking, cleaning) = (!broker.options().disable_heartbeat_checks, cleaning(broker));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = beat.tick() => {
                    let Some(inner) = weak.upgrade() else { break };
                    if let Err(err) = ServiceBroker(inner).send_heartbeat().await {
                        tracing::warn!(%err, "heartbeat failed");
                    }
                }
                _ = check.tick(), if checking => {
                    let Some(inner) = weak.upgrade() else { break };
                    ServiceBroker(inner).check_nodes();
                }
                _ = clean.tick(), if cleaning => {
                    let Some(inner) = weak.upgrade() else { break };
                    ServiceBroker(inner).remove_offline_nodes();
                }
            }
        }
    })
}

/// Whether offline nodes are forgotten at all.
fn cleaning(broker: &ServiceBroker) -> bool {
    let o = broker.options();
    !o.disable_offline_node_removing && !o.clean_offline_nodes_timeout.is_zero()
}

/// Removal of offline nodes alone, for transporters that find the nodes and check their
/// heartbeats themselves (Redis and etcd discovery). As the timers, it needs a heartbeat
/// interval.
pub(super) fn spawn_cleaner(broker: &ServiceBroker) -> JoinHandle<()> {
    if broker.options().heartbeat_interval.is_zero() || !cleaning(broker) {
        return tokio::spawn(async {});
    }
    let weak = Arc::downgrade(&broker.0);
    let mut clean = tokio::time::interval(OFFLINE_CHECK);
    tokio::spawn(async move {
        loop {
            clean.tick().await;
            let Some(inner) = weak.upgrade() else { break };
            ServiceBroker(inner).remove_offline_nodes();
        }
    })
}
