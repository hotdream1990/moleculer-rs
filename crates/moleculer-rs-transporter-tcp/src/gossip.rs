// Ported from moleculerjs/moleculer src/transporters/tcp.js (gossip part)

use std::sync::Arc;

use moleculer_rs_core::{Cluster, ClusterNode, Map, Value, json};

use crate::{frame::Kind, writer::Writer};

type Payload = Map<String, Value>;

/// Gossip protocol: nodes tell each other which nodes they know, as `[seq, cpuSeq, cpu]`.
#[derive(Clone)]
pub(crate) struct Gossip {
    cluster: Cluster,
    writer: Arc<Writer>,
}

fn uint(v: Option<&Value>) -> u64 {
    v.and_then(Value::as_u64).unwrap_or(0)
}

fn float(v: Option<&Value>) -> f64 {
    v.and_then(Value::as_f64).unwrap_or(0.0)
}

fn section<'a>(payload: &'a Payload, key: &str) -> Option<&'a Payload> {
    payload.get(key).and_then(Value::as_object)
}

/// Adds `online`/`offline` to a payload, leaving out empty ones.
fn payload(online: Payload, offline: Payload) -> Payload {
    let mut out = Payload::new();
    for (key, map) in [("online", online), ("offline", offline)] {
        if !map.is_empty() {
            out.insert(key.into(), map.into());
        }
    }
    out
}

impl Gossip {
    pub fn new(cluster: Cluster, writer: Arc<Writer>) -> Self {
        Self { cluster, writer }
    }

    fn send(&self, kind: Kind, target: &str, payload: Payload) {
        let data = match self.cluster.encode(payload) {
            Ok(data) => data,
            Err(err) => return tracing::warn!(%err, "gossip encode failed"),
        };
        let (writer, target) = (self.writer.clone(), target.to_owned());
        tokio::spawn(async move {
            if let Err(err) = writer.send(&target, kind, &data).await {
                tracing::debug!(node = target, %err, "unable to send gossip packet");
            }
        });
    }

    /// Asks a random online node, and maybe an offline one, what they know.
    pub fn send_request(&self) {
        let list = self.cluster.nodes();
        if list.len() <= 1 {
            return;
        }
        let (mut online, mut offline) = (Payload::new(), Payload::new());
        let (mut online_list, mut offline_list) = (Vec::new(), Vec::new());
        for node in &list {
            if node.available {
                online.insert(
                    node.id.to_string(),
                    json!([node.seq, node.cpu_seq, node.cpu]),
                );
                if !node.local {
                    online_list.push(node);
                }
            } else {
                if node.seq > 0 {
                    offline.insert(node.id.to_string(), node.seq.into());
                }
                offline_list.push(node);
            }
        }
        let body = payload(online, offline);
        self.send_to_random(&body, &online_list);
        if !offline_list.is_empty() {
            let ratio = offline_list.len() as f64 / (online_list.len() + 1) as f64;
            if ratio >= 1.0 || fastrand::f64() < ratio {
                self.send_to_random(&body, &offline_list);
            }
        }
    }

    fn send_to_random(&self, body: &Payload, nodes: &[&ClusterNode]) {
        if nodes.is_empty() {
            return;
        }
        let node = nodes[fastrand::usize(..nodes.len())];
        self.send(Kind::GossipReq, &node.id, body.clone());
    }

    /// A peer introduces itself on a new connection.
    pub fn process_hello(&self, msg: &[u8], remote: &str) {
        let Ok(hello) = self.cluster.decode(msg) else {
            return tracing::warn!("invalid incoming GOSSIP_HELLO packet");
        };
        let Some(sender) = hello.get("sender").and_then(Value::as_str) else {
            return;
        };
        let known = self.cluster.node(sender);
        if known.is_none() {
            let host = hello.get("host").and_then(Value::as_str).unwrap_or(remote);
            let port = uint(hello.get("port")) as u16;
            self.cluster.add_offline_node(sender, host, port);
        }
        if known.is_none_or(|n| n.udp_address.is_none()) {
            self.cluster.set_udp_address(sender, remote);
        }
    }

    pub fn process_request(&self, msg: &[u8]) {
        let Ok(req) = self.cluster.decode(msg) else {
            return tracing::warn!("invalid incoming GOSSIP_REQ packet");
        };
        let Some(sender) = req.get("sender").and_then(Value::as_str) else {
            return;
        };
        let (online, offline) = (section(&req, "online"), section(&req, "offline"));
        let (mut res_online, mut res_offline) = (Payload::new(), Payload::new());
        for node in self.cluster.nodes() {
            let id = &*node.id;
            let off = uint(offline.and_then(|o| o.get(id)));
            let on = online.and_then(|o| o.get(id)).and_then(Value::as_array);
            let seq = if off > 0 {
                off
            } else {
                uint(on.and_then(|r| r.first()))
            };
            let row = |info: Option<Value>| match info {
                Some(info) => json!([info, node.cpu_seq, node.cpu]),
                None => json!([node.cpu_seq, node.cpu]),
            };
            if seq == 0 || seq < node.seq {
                // We have newer info, or the requester doesn't know the node.
                if !node.available {
                    res_offline.insert(id.into(), node.seq.into());
                } else if let Some(info) = self.cluster.node_info(id) {
                    res_online.insert(id.into(), row(Some(info)));
                }
            } else if off > 0 {
                if !node.available {
                    if seq > node.seq {
                        self.cluster.set_seq(id, seq);
                    }
                } else if !node.local {
                    self.cluster.disconnected(id);
                    self.cluster.set_seq(id, seq);
                } else {
                    // The requester thinks we are offline: answer with a newer `seq`.
                    self.cluster.set_seq(id, seq + 1);
                    res_online.insert(id.into(), row(self.cluster.node_info(id)));
                }
            } else if let Some(on) = on.filter(|_| node.available) {
                let (cpu_seq, cpu) = (uint(on.get(1)), float(on.get(2)));
                if cpu_seq > node.cpu_seq {
                    self.cluster.heartbeat(id, cpu, cpu_seq);
                } else if cpu_seq < node.cpu_seq {
                    res_online.insert(id.into(), row(None));
                }
            }
        }
        if !res_online.is_empty() || !res_offline.is_empty() {
            self.send(Kind::GossipRes, sender, payload(res_online, res_offline));
        }
    }

    pub fn process_response(&self, msg: &[u8]) {
        let Ok(res) = self.cluster.decode(msg) else {
            return tracing::warn!("invalid incoming GOSSIP_RES packet");
        };
        let local = self.cluster.node_id();
        for (id, row) in section(&res, "online").into_iter().flatten() {
            let Some(row) = row.as_array().filter(|_| *id != local) else {
                continue;
            };
            let (info, cpu_seq, cpu) = match row.as_slice() {
                [info] => (Some(info), 0, 0.0),
                [cpu_seq, cpu] => (None, uint(Some(cpu_seq)), float(Some(cpu))),
                [info, cpu_seq, cpu, ..] => (Some(info), uint(Some(cpu_seq)), float(Some(cpu))),
                [] => continue,
            };
            let node = self.cluster.node(id);
            let info_seq = info.map(|i| uint(i.get("seq")));
            if let (Some(info), Some(seq)) = (info.filter(|i| i.is_object()), info_seq) {
                if node.as_ref().is_none_or(|n| n.seq < seq) {
                    self.cluster.process_info(id, info.clone());
                }
            }
            let known = self.cluster.node(id);
            if known.is_some_and(|n| cpu_seq > n.cpu_seq) {
                self.cluster.heartbeat(id, cpu, cpu_seq);
            }
        }
        for (id, seq) in section(&res, "offline").into_iter().flatten() {
            let seq = uint(Some(seq));
            let Some(node) = self
                .cluster
                .node(id)
                .filter(|n| *id != local && n.seq < seq)
            else {
                continue;
            };
            if node.available {
                self.cluster.disconnected(id);
            }
            self.cluster.set_seq(id, seq);
        }
    }
}
