// Ported from moleculerjs/moleculer src/service-broker.js (ping) and src/transit.js
// (sendPing, processPong)

use std::{sync::Arc, time::Duration};

use futures_util::future::join_all;
use serde_json::{Map, Value, json};
use tokio::sync::oneshot;

use super::{Transit, load::now_ms, lock};
use crate::{
    ServiceBroker,
    packets::{PacketType, PingPacket},
};

/// Forgets a waiting ping however it ends: answered, timed out or cancelled.
struct Waiting<'a>(&'a Transit, &'a str);

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        lock(&self.0.pings).remove(self.1);
    }
}

impl ServiceBroker {
    /// Pings a node: `{ nodeID, elapsedTime, timeDiff }`, or `None` without an answer in
    /// `timeout`.
    pub async fn ping(&self, node_id: &str, timeout: Duration) -> Option<Value> {
        let transit = self.transit()?;
        let id = self.uid();
        let (tx, rx) = oneshot::channel();
        lock(&transit.pings).insert(id.clone(), tx);
        let _waiting = Waiting(transit, &id);
        let ping = PingPacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            id: id.clone(),
            time: now_ms(),
            arrived: None,
        };
        match transit
            .publish(PacketType::Ping, Some(node_id), &ping)
            .await
        {
            Ok(()) => tokio::time::timeout(timeout, rx).await.ok()?.ok(),
            Err(err) => {
                tracing::debug!(%err, "ping failed");
                None
            }
        }
    }

    /// Pings every available remote node; nodes without an answer map to `null`.
    pub async fn ping_all(&self, timeout: Duration) -> Map<String, Value> {
        let Some(transit) = self.transit() else {
            return Map::new();
        };
        let nodes: Vec<Arc<str>> = lock(&transit.nodes)
            .iter()
            .filter(|(_, n)| n.available)
            .map(|(id, _)| id.clone())
            .collect();
        let pongs = join_all(nodes.iter().map(|id| self.ping(id, timeout))).await;
        let pairs = nodes.iter().zip(pongs);
        pairs
            .map(|(id, pong)| (id.to_string(), pong.unwrap_or(Value::Null)))
            .collect()
    }

    /// A `PONG` arrived: answers a waiting ping and emits `$node.pong`.
    pub(super) fn pong(&self, pong: &PingPacket) {
        self.pong_received(pong);
        let Some(transit) = self.transit() else {
            return;
        };
        let now = now_ms();
        // Saturating: both times come from the other node.
        let elapsed = now.saturating_sub(pong.time);
        let diff = pong
            .arrived
            .map_or(0.0, |at| {
                now.saturating_sub(at) as f64 - elapsed as f64 / 2.0
            })
            .round();
        if let Some(registry) = self.metrics() {
            registry
                .core()
                .transit
                .pong(&pong.sender, elapsed as f64, diff);
        }
        let value = json!({
            "nodeID": pong.sender,
            "elapsedTime": elapsed,
            "timeDiff": diff as i64,
            "id": pong.id,
        });
        if let Some(waiting) = lock(&transit.pings).remove(&pong.id) {
            let _ = waiting.send(value.clone());
        }
        self.spawn_internal("$node.pong", value);
    }
}
