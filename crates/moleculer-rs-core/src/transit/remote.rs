// Ported from moleculerjs/moleculer src/transit.js (requests, responses, ping)

use std::{sync::Arc, time::Duration};

use serde_json::{Map, Value};
use tokio::sync::oneshot;

use super::{Pending, Transit, lock, streams};
use crate::{
    ActionHandler, Context, Error, Meta, Result, ServiceBroker,
    packets::{PacketType, PingPacket, RequestPacket, ResponsePacket},
    stream::Stream,
};

/// Handler of every remote action endpoint: sends `REQ` and waits for `RES`.
pub(crate) fn remote_handler() -> ActionHandler {
    Arc::new(|ctx: Context| {
        let broker = ctx.broker.clone();
        Box::pin(broker.request_remote(ctx))
    })
}

/// Removes the pending request when the call ends, including on timeout.
struct PendingGuard<'a> {
    transit: &'a Transit,
    id: Arc<str>,
}

impl Drop for PendingGuard<'_> {
    fn drop(&mut self) {
        lock(&self.transit.pending).remove(&self.id);
    }
}

impl Transit {
    pub(super) fn resolve(&self, packet: ResponsePacket) {
        let Some(answer) = self.response_stream(packet) else {
            return;
        };
        if let Some(pending) = lock(&self.pending).remove(&answer.0.id) {
            let _ = pending.tx.send(answer);
        }
    }

    /// Fails the calls waiting on a node that left.
    pub(super) fn reject_pending(&self, node_id: &str) {
        lock(&self.pending).retain(|_, p| &*p.node_id != node_id);
    }
}

impl ServiceBroker {
    async fn request_remote(self, ctx: Context) -> Result<Value> {
        let transit = self
            .transit()
            .ok_or_else(|| Error::server("no transporter"))?;
        let action = ctx.action.clone().unwrap_or_else(|| "".into());
        let node_id = ctx.node_id.clone();
        let (tx, rx) = oneshot::channel();
        lock(&transit.pending).insert(
            ctx.id.clone(),
            Pending {
                node_id: node_id.clone(),
                tx,
            },
        );
        let _guard = PendingGuard {
            transit,
            id: ctx.id.clone(),
        };
        let meta = ctx.meta.clone();
        let mut headers = Map::new();
        let (stream, seq) = match &ctx.stream {
            Some(s) => streams::open(&mut headers, s),
            None => (None, None),
        };
        let packet = RequestPacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            id: ctx.id,
            action: action.clone(),
            params: ctx.params,
            meta: meta.to_map(),
            headers,
            timeout: ctx.timeout.map(|t| t.as_secs_f64() * 1000.0),
            level: ctx.level,
            tracing: ctx.tracing,
            parent_id: ctx.parent_id,
            request_id: Some(ctx.request_id),
            caller: ctx.caller,
            stream,
            seq,
        };
        transit
            .publish(PacketType::Request, Some(&node_id), &packet)
            .await?;
        if let Some(out) = ctx.stream {
            let chunk = streams::request_chunk(&packet);
            let pump = streams::pump(
                self.clone(),
                PacketType::Request,
                node_id.clone(),
                out,
                chunk,
            );
            tokio::spawn(pump);
        }
        let (res, stream) = rx
            .await
            .map_err(|_| Error::request_rejected(&action, &node_id))?;
        if let Some(stream) = stream {
            meta.set_reply(stream);
        }
        meta.extend(res.meta);
        if res.success {
            return Ok(res.data);
        }
        let mut err = res
            .error
            .unwrap_or_else(|| Error::server("Missing error in response"));
        err.node_id.get_or_insert_with(|| res.sender.to_string());
        Err(err)
    }

    pub(super) async fn handle_request(
        self,
        p: RequestPacket,
        stream: Option<Stream>,
    ) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        let (id, sender) = (p.id.clone(), p.sender.clone());
        let meta = Meta::from_map(p.meta);
        let result = match self.registry().local_action(&p.action, self.node_id()) {
            Ok(ep) => {
                let ctx = Context {
                    id: p.id.clone(),
                    broker: self.clone(),
                    node_id: sender.clone(),
                    action: Some(ep.def.name.clone()),
                    event: None,
                    service: Some(ep.def.service.clone()),
                    params: p.params,
                    meta: meta.clone(),
                    level: p.level.max(1),
                    request_id: p.request_id.unwrap_or(p.id),
                    parent_id: p.parent_id,
                    caller: p.caller,
                    tracing: p.tracing,
                    span: None,
                    timeout: p
                        .timeout
                        .filter(|ms| *ms > 0.0)
                        .map(|ms| Duration::from_secs_f64(ms / 1000.0)),
                    stream,
                    deadline: None,
                };
                (ep.handler)(ctx).await
            }
            Err(err) => Err(err),
        };
        let (success, data, error) = match result {
            Ok(data) => (true, data, None),
            Err(mut err) => {
                err.node_id.get_or_insert_with(|| self.node_id().to_owned());
                (false, Value::Null, Some(err))
            }
        };
        let packet = ResponsePacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            id,
            success,
            data,
            error,
            meta: meta.to_map(),
            headers: Map::new(),
            stream: None,
            seq: None,
        };
        let Some(out) = meta.take_reply().filter(|_| packet.success) else {
            return transit
                .publish(PacketType::Response, Some(&sender), &packet)
                .await;
        };
        // Streamed answer: an opening packet, then the chunks.
        let mut packet = packet;
        (packet.stream, packet.seq) = streams::open(&mut packet.headers, &out);
        transit
            .publish(PacketType::Response, Some(&sender), &packet)
            .await?;
        let chunk = streams::response_chunk(&packet);
        // Boxed: keeps the common request future small.
        Box::pin(streams::pump(
            self.clone(),
            PacketType::Response,
            sender,
            out,
            chunk,
        ))
        .await;
        Ok(())
    }

    pub(super) async fn send_pong(self, ping: PingPacket) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        let pong = PingPacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            id: ping.id,
            time: ping.time,
            arrived: Some(super::load::now_ms()),
        };
        transit
            .publish(PacketType::Pong, Some(&ping.sender), &pong)
            .await
    }
}
