// Ported from moleculerjs/moleculer src/transit.js (messageHandler)

use serde_json::json;

use super::{lock, spawn_logged, streams::Routed};
use crate::{
    Error, ServiceBroker,
    packets::{Loose, Packet, PacketType},
    transporter::{take_wanted, track},
};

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
    pub(super) fn receive(&self, kind: PacketType, data: &[u8]) {
        let tracked = take_wanted();
        let Some(transit) = self.transit() else {
            return;
        };
        let packet = match Packet::decode(kind, data, transit.serializer) {
            Ok(packet) => packet,
            Err(err) => {
                tracing::warn!(?kind, %err, "invalid packet");
                // Moleculer only logs a packet it cannot read, but checks the version of any
                // packet that parses, whatever its shape.
                if !self.options().disable_version_check
                    && let Ok(Loose(any)) = transit.serializer.decode(data)
                    && any.get("ver") != Some(&json!(&*transit.ver))
                {
                    let (ver, sender) = (any.get("ver"), any.get("sender"));
                    self.transit_error(&version_mismatch(&transit.ver, json!(sender), json!(ver)));
                }
                return;
            }
        };
        if let Some(registry) = transit.metrics.get() {
            registry.core().transit.received(kind, data.len());
        }
        let (ver, sender) = packet.header();
        if *ver != *transit.ver && !self.options().disable_version_check {
            tracing::warn!(%sender, ver, "protocol version mismatch");
            return self.transit_error(&version_mismatch(&transit.ver, json!(sender), json!(ver)));
        }
        if **sender == *self.node_id() {
            match &packet {
                Packet::Info(p) if *p.instance_id != *transit.instance_id => {
                    // Moleculer's `broker.fatal` ends the process; this stops the broker, and
                    // `run` returns this error.
                    tracing::error!(%sender, "nodeID conflict, use unique node IDs; stopping");
                    let reason = format!("nodeID conflict: '{sender}' is used by another node");
                    // One stop is enough, however many INFO packets come.
                    if lock(&self.0.fatal).replace(reason).is_some() {
                        return;
                    }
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
            Packet::Request(p) => match transit.request_stream(p) {
                Routed::Run(p, stream) => {
                    // The next chunks of a stream may only come once this packet is
                    // acknowledged, and the handler waits for them.
                    let done = (tracked && stream.is_none()).then(track);
                    broker.handle_request(p, stream, done);
                }
                Routed::Refused(p, err) => broker.refuse_request(p, err),
                Routed::Taken => {}
            },
            Packet::Response(p) => transit.resolve(p),
            Packet::Event(p) => {
                let done = tracked.then(track);
                spawn_logged(async move {
                    let _done = done;
                    broker.handle_event(p).await
                });
            }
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

/// `ProtocolVersionMismatchError` of a packet from `sender` with version `received`.
fn version_mismatch(actual: &str, sender: serde_json::Value, received: serde_json::Value) -> Error {
    let data = json!({ "nodeID": sender, "actual": actual, "received": received });
    Error::protocol_version_mismatch(data)
}
