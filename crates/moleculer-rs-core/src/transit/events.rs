// Ported from moleculerjs/moleculer src/transit.js (events)

use std::sync::Arc;

use futures_util::future::join_all;
use serde_json::Map;

use super::Transit;
use crate::{
    BoxFuture, Context, EventInfo, EventType, Meta, Result, ServiceBroker,
    dispatch::deliver_local,
    packets::{EventPacket, PacketType},
    registry::EventEndpoint,
    strategy::Hint,
};

impl ServiceBroker {
    pub(super) async fn handle_event(self, p: EventPacket) -> Result<()> {
        if self.0.stopping.load(std::sync::atomic::Ordering::Acquire) {
            tracing::warn!(event = %p.event, node = %p.sender, "event dropped, broker is stopping");
            return Ok(());
        }
        let kind = if p.broadcast {
            EventType::Broadcast
        } else {
            EventType::Emit
        };
        let groups = p.groups.unwrap_or_default();
        let hint = Hint::none();
        let endpoints = self
            .registry()
            .events(&p.event, &groups, p.broadcast, true, &hint);
        let ctx = Context {
            request_id: p.request_id.unwrap_or_else(|| p.id.clone()),
            id: p.id,
            broker: self.clone(),
            node_id: p.sender,
            action: None,
            event: Some(EventInfo {
                name: p.event,
                kind,
                groups,
            }),
            service: None,
            params: p.data,
            meta: {
                let meta = Meta::from_map(p.meta);
                meta.set_headers(p.headers);
                meta
            },
            level: p.level.max(1),
            parent_id: p.parent_id,
            caller: p.caller,
            // `!!payload.tracing`: an event its sender did not trace is never sampled here.
            tracing: Some(p.tracing == Some(true)),
            span: None,
            timeout: None,
            stream: None,
            deadline: None,
        };
        // A handler that panics fails alone; its error is logged there.
        let _ = deliver_local(ctx, &endpoints, true).await;
        Ok(())
    }

    /// Sends an event to the remote endpoints: one packet per node.
    pub(crate) async fn send_remote_events(
        &self,
        base: &Context,
        endpoints: &[Arc<EventEndpoint>],
        broadcast: bool,
    ) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        let Some(event) = &base.event else {
            return Ok(());
        };
        let mut targets: Vec<(Arc<str>, Vec<String>)> = Vec::new();
        for ep in endpoints.iter().filter(|ep| ep.handler.is_none()) {
            let i = match targets.iter().position(|(node, _)| *node == ep.node_id) {
                Some(i) => i,
                None => {
                    targets.push((ep.node_id.clone(), Vec::new()));
                    targets.len() - 1
                }
            };
            targets[i].1.push(ep.def.group.to_string());
        }
        let send = |(node_id, groups): (Arc<str>, Vec<String>)| {
            let groups = match broadcast {
                true => Some(event.groups.clone()).filter(|g| !g.is_empty()),
                false => Some(groups),
            };
            let packet = self.event_packet(transit, base, groups, broadcast);
            transit.send(PacketType::Event, Some(&node_id), &packet)
        };
        if targets.len() == 1
            && let Some(target) = targets.pop()
        {
            return send(target)?.await;
        }
        send_all(targets.into_iter().map(send).collect()).await
    }

    /// The `EVENT` packet of an event context.
    pub(super) fn event_packet(
        &self,
        transit: &Transit,
        base: &Context,
        groups: Option<Vec<String>>,
        broadcast: bool,
    ) -> EventPacket {
        EventPacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            id: self.uid(),
            event: base
                .event
                .as_ref()
                .map_or_else(|| "".into(), |e| e.name.clone()),
            data: base.params.clone(),
            groups,
            broadcast,
            meta: base.meta.to_map(),
            headers: match transit.v4 {
                true => Map::new(),
                false => base.meta.headers(),
            },
            level: base.level,
            tracing: base.tracing,
            parent_id: base.parent_id.clone(),
            request_id: Some(base.request_id.clone()),
            caller: base.caller.clone(),
            need_ack: None,
        }
    }
}

/// Awaits the sends together, so a node that fails or hangs does not keep the others from
/// their packet; returns the first error.
pub(super) async fn send_all(sends: Vec<Result<BoxFuture<Result<()>>>>) -> Result<()> {
    let sends = sends.into_iter().map(|send| async move { send?.await });
    join_all(sends).await.into_iter().collect()
}
