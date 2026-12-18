// Ported from moleculerjs/moleculer src/transit.js (request and response streams)

use std::{collections::BTreeMap, sync::Arc};

use serde::Serialize;
use serde_json::{Map, Value};
use tokio::sync::mpsc::UnboundedSender;

use super::{Transit, lock};
use crate::{
    Error, Result, ServiceBroker,
    packets::{PacketType, RequestPacket, ResponsePacket},
    stream::{Chunk, Stream},
};

const OBJECT_MODE: &str = "$streamObjectMode";
const ERROR: &str = "$streamError";

/// Where a packet carries the markers of a stream: `headers`, or `meta` in protocol version 4.
fn markers<'a>(
    v4: bool,
    meta: &'a Map<String, Value>,
    headers: &'a Map<String, Value>,
) -> &'a Map<String, Value> {
    if v4 { meta } else { headers }
}

/// A packet of a stream; `T` is the opening packet (seq 0).
pub(super) enum Piece<T> {
    Start(T),
    Chunk(Value),
    End,
    Fail(Error),
}

/// Puts the packets of one incoming stream back in `seq` order.
pub(super) struct Inbound<T> {
    /// Node sending the stream.
    pub sender: Arc<str>,
    tx: UnboundedSender<Result<Chunk>>,
    stream: Option<Stream>,
    object_mode: bool,
    next: u64,
    pool: BTreeMap<u64, Piece<T>>,
}

impl<T> Inbound<T> {
    fn new(sender: Arc<str>, headers: &Map<String, Value>) -> Self {
        let object_mode = headers.get(OBJECT_MODE) == Some(&Value::Bool(true));
        let (tx, stream) = Stream::unbounded(object_mode);
        Self {
            sender,
            tx,
            stream: Some(stream),
            object_mode,
            next: 0,
            pool: BTreeMap::new(),
        }
    }

    /// Applies a packet. Returns the opening packet with the stream once seq 0 is in, and
    /// whether the stream is over.
    fn push(&mut self, seq: u64, piece: Piece<T>) -> (Option<(T, Stream)>, bool) {
        if seq != self.next {
            if seq > self.next {
                self.pool.insert(seq, piece);
            }
            return (None, false);
        }
        let (mut started, mut piece) = (None, piece);
        loop {
            self.next += 1;
            match piece {
                Piece::Start(packet) => started = self.stream.take().map(|s| (packet, s)),
                Piece::Chunk(value) => {
                    let _ = self.tx.send(Ok(Chunk::from_wire(value, self.object_mode)));
                }
                Piece::End => return (started, true),
                Piece::Fail(err) => {
                    let _ = self.tx.send(Err(err));
                    return (started, true);
                }
            }
            match self.pool.remove(&self.next) {
                Some(next) => piece = next,
                None => return (started, false),
            }
        }
    }

    fn close(self, reason: Error) {
        let _ = self.tx.send(Err(reason));
    }
}

impl Transit {
    /// Routes a stream `REQ`. Returns the request to run, with its stream when it opens one.
    pub(super) fn request_stream(
        &self,
        p: RequestPacket,
    ) -> Option<(RequestPacket, Option<Stream>)> {
        let mut streams = lock(&self.req_streams);
        let seq = p.seq.unwrap_or(0);
        if p.stream != Some(true) && seq == 0 && !streams.contains_key(&p.id) {
            return Some((p, None));
        }
        let id = p.id.clone();
        let entry = streams.entry(id.clone()).or_insert_with(|| {
            Inbound::new(p.sender.clone(), markers(self.v4, &p.meta, &p.headers))
        });
        let piece = match (seq, p.stream) {
            (0, _) => Piece::Start(p),
            (_, Some(true)) => Piece::Chunk(p.params),
            _ => match markers(self.v4, &p.meta, &p.headers).get(ERROR).cloned() {
                Some(err) => Piece::Fail(serde_json::from_value(err).unwrap_or_else(Error::from)),
                None => Piece::End,
            },
        };
        let (started, done) = entry.push(seq, piece);
        if done {
            streams.remove(&id);
        }
        started.map(|(p, stream)| (p, Some(stream)))
    }

    /// Routes a stream `RES`. Returns the response that answers the call, with its stream.
    pub(super) fn response_stream(
        &self,
        p: ResponsePacket,
    ) -> Option<(ResponsePacket, Option<Stream>)> {
        let mut streams = lock(&self.res_streams);
        let seq = p.seq.unwrap_or(0);
        if p.stream != Some(true) && seq == 0 && !streams.contains_key(&p.id) {
            return Some((p, None));
        }
        let id = p.id.clone();
        let entry = streams.entry(id.clone()).or_insert_with(|| {
            Inbound::new(p.sender.clone(), markers(self.v4, &p.meta, &p.headers))
        });
        let piece = match (seq, p.stream) {
            (0, _) => Piece::Start(p),
            (_, Some(true)) => Piece::Chunk(p.data),
            _ if !p.success => {
                Piece::Fail(p.error.unwrap_or_else(|| Error::server("Stream failed")))
            }
            _ => Piece::End,
        };
        let (started, done) = entry.push(seq, piece);
        if done {
            streams.remove(&id);
        }
        started.map(|(p, stream)| (p, Some(stream)))
    }

    /// Ends the streams coming from a node that left.
    pub(super) fn close_streams(&self, node_id: &str) {
        let reason = || Error::server(format!("Stream closed by '{node_id}'"));
        let mut reqs = lock(&self.req_streams);
        let gone: Vec<_> = reqs
            .iter()
            .filter(|(_, s)| &*s.sender == node_id)
            .map(|(id, _)| id.clone())
            .collect();
        gone.into_iter()
            .filter_map(|id| reqs.remove(&id))
            .for_each(|s| s.close(reason()));
        let mut ress = lock(&self.res_streams);
        let gone: Vec<_> = ress
            .iter()
            .filter(|(_, s)| &*s.sender == node_id)
            .map(|(id, _)| id.clone())
            .collect();
        gone.into_iter()
            .filter_map(|id| ress.remove(&id))
            .for_each(|s| s.close(reason()));
    }
}

/// An outgoing stream packet after the opening one.
pub(super) enum Out {
    Chunk(Value),
    End,
    Fail(Error),
}

/// Sends `stream` as packets numbered from 1, built by `packet`, then the closing one.
pub(super) async fn pump<T: Serialize>(
    broker: ServiceBroker,
    kind: PacketType,
    target: Arc<str>,
    stream: Stream,
    packet: impl Fn(u64, Out) -> T,
) {
    let Some(transit) = broker.transit() else {
        return;
    };
    let max = broker.options().max_chunk_size;
    let mut seq = 0;
    loop {
        let (outs, last) = match stream.next().await {
            Some(Ok(Chunk::Bytes(bytes))) if max > 0 && bytes.len() > max => {
                let parts = bytes.chunks(max);
                (
                    parts
                        .map(|b| Out::Chunk(Chunk::Bytes(b.to_vec()).into_value()))
                        .collect(),
                    false,
                )
            }
            Some(Ok(chunk)) => (vec![Out::Chunk(chunk.into_value())], false),
            Some(Err(err)) => (vec![Out::Fail(err)], true),
            None => (vec![Out::End], true),
        };
        for out in outs {
            seq += 1;
            if let Err(err) = transit
                .publish(kind, Some(&target), &packet(seq, out))
                .await
            {
                return tracing::warn!(%err, "unable to send stream packet");
            }
        }
        if last {
            return;
        }
    }
}

/// Copies of a request packet carrying the stream chunks.
pub(super) fn request_chunk(
    base: &RequestPacket,
    v4: bool,
) -> impl Fn(u64, Out) -> RequestPacket + use<> {
    let mut base = base.clone();
    // Meta goes with the first packet only, as in Moleculer.
    base.meta = Map::new();
    move |seq, out| {
        let mut p = base.clone();
        p.seq = Some(seq);
        p.params = Value::Null;
        p.stream = Some(false);
        match out {
            Out::Chunk(value) => (p.stream, p.params) = (Some(true), value),
            Out::End => {}
            Out::Fail(err) => {
                let err = serde_json::to_value(err).unwrap_or_default();
                let marks = if v4 { &mut p.meta } else { &mut p.headers };
                marks.insert(ERROR.into(), err);
            }
        }
        p
    }
}

/// Copies of a response packet carrying the stream chunks.
pub(super) fn response_chunk(base: &ResponsePacket) -> impl Fn(u64, Out) -> ResponsePacket + use<> {
    let base = base.clone();
    move |seq, out| {
        let mut p = base.clone();
        p.seq = Some(seq);
        p.stream = Some(false);
        match out {
            Out::Chunk(value) => (p.stream, p.data) = (Some(true), value),
            Out::End => {}
            Out::Fail(err) => (p.success, p.error) = (false, Some(err)),
        }
        p
    }
}

/// Opens a stream on a packet: `stream`, `seq` 0 and the object mode marker, put in `marks`
/// (the packet's headers, or its meta in protocol version 4).
pub(super) fn open(marks: &mut Map<String, Value>, stream: &Stream) -> (Option<bool>, Option<u64>) {
    if stream.object_mode() {
        marks.insert(OBJECT_MODE.into(), Value::Bool(true));
    }
    (Some(true), Some(0))
}

/// Request headers as the handler sees them: without the stream markers, as in Moleculer.
pub(super) fn without_markers(mut headers: Map<String, Value>) -> Map<String, Value> {
    if !headers.is_empty() {
        headers.remove(OBJECT_MODE);
    }
    headers
}

/// The object mode marker of a stream request in protocol version 4, which the handler must not
/// see in its meta.
pub(super) fn remove_marker(meta: &mut Map<String, Value>) {
    meta.remove(OBJECT_MODE);
}
