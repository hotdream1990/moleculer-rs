// Ported from moleculerjs/moleculer src/transit.js (request and response streams)

use std::{
    collections::{BTreeMap, HashMap, hash_map::Entry},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    },
    time::{Duration, Instant},
};

use serde::Serialize;
use serde_json::{Map, Value};
use tokio::sync::{
    mpsc::{UnboundedSender, unbounded_channel},
    oneshot,
};

use super::{Transit, lock};
use crate::{
    Error, Result, ServiceBroker,
    packets::{PacketType, RequestPacket, ResponsePacket},
    payload::Payload,
    stream::{Chunk, Stream},
};

const OBJECT_MODE: &str = "$streamObjectMode";
const ERROR: &str = "$streamError";

/// Most streams open at once, in each direction. A peer cannot make a node hold more.
const MAX_OPEN_STREAMS: usize = 1024;
/// Most chunks of one stream kept while an earlier one is missing.
const MAX_POOLED_CHUNKS: usize = 256;
/// Most estimated bytes of those chunks.
const MAX_POOLED_BYTES: usize = 16 * 1024 * 1024;
/// Most estimated bytes of those chunks over all incoming streams of a node.
const MAX_TOTAL_POOLED_BYTES: usize = 64 * 1024 * 1024;
/// With [`MAX_OPEN_STREAMS`] open, one that got no packet for this long is closed to make room,
/// as its sender is gone or stuck.
const IDLE_TIMEOUT: Duration = Duration::from_secs(300);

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
    Chunk(Payload),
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
    /// Pieces that came before an earlier one, with their estimated size.
    pool: BTreeMap<u64, (usize, Piece<T>)>,
    pooled: usize,
    /// `pooled` of all the streams of the node.
    total: Arc<AtomicUsize>,
    /// Time of the last packet.
    last: Instant,
    /// Closed for too many chunks out of order. A request stream stays until its last packet,
    /// so that a late chunk does not open it again.
    broken: bool,
}

impl<T> Inbound<T> {
    fn new(sender: Arc<str>, headers: &Map<String, Value>, total: &Arc<AtomicUsize>) -> Self {
        let object_mode = headers.get(OBJECT_MODE) == Some(&Value::Bool(true));
        let (tx, stream) = Stream::unbounded(object_mode);
        Self {
            sender,
            tx,
            stream: Some(stream),
            object_mode,
            next: 0,
            pool: BTreeMap::new(),
            pooled: 0,
            total: total.clone(),
            last: Instant::now(),
            broken: false,
        }
    }

    /// Takes the object mode of the opening packet: a chunk that came before it may not carry
    /// the marker (protocol version 4 sends `meta` once). Nothing was read yet.
    fn opening(&mut self, headers: &Map<String, Value>) {
        let object_mode = headers.get(OBJECT_MODE) == Some(&Value::Bool(true));
        if object_mode != self.object_mode && self.stream.is_some() && !self.broken {
            let (tx, stream) = Stream::unbounded(object_mode);
            (self.tx, self.stream, self.object_mode) = (tx, Some(stream), object_mode);
        }
    }

    /// Applies a packet. Returns the opening packet with the stream once seq 0 is in, and
    /// whether the stream is over.
    fn push(&mut self, seq: u64, piece: Piece<T>) -> (Option<(T, Stream)>, bool) {
        self.last = Instant::now();
        if self.broken {
            // The reader has its error. The request is still to run, or the last packet of a
            // running one ends this.
            let (started, done) = match piece {
                Piece::Start(packet) => (self.stream.take().map(|s| (packet, s)), true),
                Piece::End | Piece::Fail(_) => (None, self.stream.is_none()),
                Piece::Chunk(_) => (None, false),
            };
            self.broken = !done;
            return (started, done);
        }
        if seq != self.next {
            // A pool that is full ends the stream.
            let closing = matches!(piece, Piece::End | Piece::Fail(_));
            let over = seq > self.next && !self.hold(seq, piece);
            if over {
                // With the closing packet of a running stream, nothing more comes.
                self.broken = !(closing && self.stream.is_none());
                // The reader gets the end after the error, not a wait for the last packet.
                self.tx = unbounded_channel().0;
                self.pool.clear();
                self.total.fetch_sub(self.pooled, Ordering::Relaxed);
                self.pooled = 0;
            }
            return (None, over);
        }
        let (mut started, mut piece) = (None, piece);
        loop {
            self.next = self.next.saturating_add(1);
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
                Some((size, next)) => {
                    self.pooled = self.pooled.saturating_sub(size);
                    self.total.fetch_sub(size, Ordering::Relaxed);
                    piece = next;
                }
                None => return (started, false),
            }
        }
    }

    /// Keeps a piece until the ones before it come. Past the limits the piece is dropped, the
    /// reader gets an error and this returns false.
    fn hold(&mut self, seq: u64, piece: Piece<T>) -> bool {
        if self.pool.contains_key(&seq) {
            return true;
        }
        let size = match &piece {
            Piece::Chunk(Payload::Json(value)) => weight(value),
            Piece::Chunk(Payload::Bytes(data)) => data.len(),
            Piece::Fail(err) => {
                let data = err.data.as_ref().map_or(0, weight);
                err.message.len() + err.stack.as_ref().map_or(0, String::len) + data
            }
            _ => 0,
        };
        if self.pool.len() >= MAX_POOLED_CHUNKS
            || self.pooled.saturating_add(size) > MAX_POOLED_BYTES
            || !reserve(&self.total, size)
        {
            tracing::warn!(node = %self.sender, "stream closed, too many chunks out of order");
            let _ = self
                .tx
                .send(Err(Error::server("Stream chunks arrived out of order")));
            return false;
        }
        self.pooled += size;
        self.pool.insert(seq, (size, piece));
        true
    }

    fn close(self, reason: Error) {
        let _ = self.tx.send(Err(reason));
    }
}

impl<T> Drop for Inbound<T> {
    fn drop(&mut self) {
        self.total.fetch_sub(self.pooled, Ordering::Relaxed);
    }
}

/// Adds `size` to the pooled bytes of the node, unless that would pass the limit.
fn reserve(total: &AtomicUsize, size: usize) -> bool {
    let before = total.fetch_add(size, Ordering::Relaxed);
    let fits = before.saturating_add(size) <= MAX_TOTAL_POOLED_BYTES;
    if !fits {
        total.fetch_sub(size, Ordering::Relaxed);
    }
    fits
}

/// Rough size of a value on the wire.
fn weight(value: &Value) -> usize {
    match value {
        Value::String(text) => text.len(),
        Value::Array(items) => items.iter().map(weight).sum::<usize>() + 2,
        Value::Object(map) => map.iter().map(|(k, v)| k.len() + weight(v)).sum::<usize>() + 2,
        _ => 4,
    }
}

/// Closes the streams that got no packet for [`IDLE_TIMEOUT`]. Runs when a stream opens with no
/// room left, so a quiet stream that still lives is not closed before that.
fn sweep<T>(streams: &mut HashMap<Arc<str>, Inbound<T>>) {
    let now = Instant::now();
    let idle = |s: &Inbound<T>| now.duration_since(s.last) >= IDLE_TIMEOUT;
    if !streams.values().any(idle) {
        return;
    }
    let gone: Vec<_> = streams
        .iter()
        .filter(|(_, s)| idle(s))
        .map(|(id, _)| id.clone())
        .collect();
    for stream in gone.into_iter().filter_map(|id| streams.remove(&id)) {
        stream.close(Error::server("Stream timed out"));
    }
}

enum Admitted<'a, T> {
    Open(&'a mut Inbound<T>),
    /// The stream would open, but [`MAX_OPEN_STREAMS`] are open.
    Full,
    Dropped,
}

/// The stream a packet belongs to, opened when `may_open` and there is room. A packet is dropped
/// when its stream is not open (never was, or was closed) or it comes from another node than the
/// one that opened the stream.
fn admit<'a, T>(
    streams: &'a mut HashMap<Arc<str>, Inbound<T>>,
    id: &Arc<str>,
    sender: &Arc<str>,
    may_open: bool,
    headers: &Map<String, Value>,
    total: &Arc<AtomicUsize>,
) -> Admitted<'a, T> {
    if may_open && streams.len() >= MAX_OPEN_STREAMS && !streams.contains_key(id) {
        sweep(streams);
    }
    let open = streams.len();
    match streams.entry(id.clone()) {
        Entry::Occupied(entry) if entry.get().sender == *sender => Admitted::Open(entry.into_mut()),
        Entry::Occupied(_) => {
            tracing::debug!(node = %sender, %id, "stream packet dropped, it is from another node");
            Admitted::Dropped
        }
        Entry::Vacant(_) if !may_open => Admitted::Dropped,
        Entry::Vacant(_) if open >= MAX_OPEN_STREAMS => {
            tracing::warn!(node = %sender, "stream refused, too many streams are open");
            Admitted::Full
        }
        Entry::Vacant(slot) => {
            Admitted::Open(slot.insert(Inbound::new(sender.clone(), headers, total)))
        }
    }
}

/// Error for a stream there is no room for; another try, or another node, may take it.
fn too_many_streams() -> Error {
    Error::new("Too many streams are open", 429, "TOO_MANY_STREAMS").retryable()
}

/// What to do with a `REQ`.
pub(super) enum Routed {
    Run(RequestPacket, Option<Stream>),
    /// Answered with the error instead of run.
    Refused(RequestPacket, Error),
    /// Part of a stream, or dropped.
    Taken,
}

impl Transit {
    /// Routes a `REQ`: the request to run, with its stream when it opens one.
    pub(super) fn request_stream(&self, p: RequestPacket) -> Routed {
        let mut streams = lock(&self.req_streams);
        let seq = p.seq.unwrap_or(0);
        if p.stream != Some(true) && seq == 0 && !streams.contains_key(&p.id) {
            return Routed::Run(p, None);
        }
        let id = p.id.clone();
        // The opening packet makes a stream, and so does a chunk that overtook it, if it is
        // close enough to be kept.
        let may_open = seq == 0 || (p.stream == Some(true) && seq <= MAX_POOLED_CHUNKS as u64);
        let headers = markers(self.v4, &p.meta, &p.headers);
        let total = &self.pooled_bytes;
        let entry = match admit(&mut streams, &id, &p.sender, may_open, headers, total) {
            Admitted::Open(entry) => entry,
            Admitted::Full if seq == 0 => return Routed::Refused(p, too_many_streams()),
            _ => return Routed::Taken,
        };
        if seq == 0 {
            entry.opening(headers);
        }
        let piece = match (seq, p.stream) {
            (0, _) => Piece::Start(p),
            (_, Some(true)) => Piece::Chunk(p.params),
            _ => match markers(self.v4, &p.meta, &p.headers).get(ERROR).cloned() {
                Some(err) => Piece::Fail(serde_json::from_value(err).unwrap_or_else(Error::from)),
                None => Piece::End,
            },
        };
        let (started, done) = entry.push(seq, piece);
        if done && !entry.broken {
            streams.remove(&id);
        }
        match started {
            Some((p, stream)) => Routed::Run(p, Some(stream)),
            None => Routed::Taken,
        }
    }

    /// Routes a stream `RES`. Returns the response that answers the call, with its stream; an
    /// error response of this node when the stream cannot be taken.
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
        // Only an answer to a call that waits for it, from the node asked, makes a stream.
        // Locks are taken in this order: a stream map, then `pending`, never the other way.
        let awaited = lock(&self.pending)
            .get(&id)
            .is_some_and(|waiting| waiting.expects(&p.sender));
        let (ver, sender) = (p.ver.clone(), p.sender.clone());
        let refused = |error| {
            let packet = ResponsePacket {
                ver,
                sender,
                id: id.clone(),
                success: false,
                data: Payload::default(),
                error: Some(error),
                meta: Map::new(),
                headers: Map::new(),
                stream: None,
                seq: None,
            };
            Some((packet, None))
        };
        let headers = markers(self.v4, &p.meta, &p.headers);
        let total = &self.pooled_bytes;
        let entry = match admit(&mut streams, &id, &p.sender, awaited, headers, total) {
            Admitted::Open(entry) => entry,
            Admitted::Full => return refused(too_many_streams()),
            Admitted::Dropped => return None,
        };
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
            // Ended before its opening packet: the call would never be answered.
            let unopened = entry.stream.is_some();
            streams.remove(&id);
            if unopened && awaited {
                return refused(Error::server("Stream chunks arrived out of order"));
            }
        }
        started.map(|(p, stream)| (p, Some(stream)))
    }

    /// Ends the streams coming from a node that left.
    pub(super) fn close_streams(&self, node_id: &str) {
        let reason = || Error::server(format!("Stream closed by '{node_id}'"));
        close(&self.req_streams, |sender| sender == node_id, reason);
        close(&self.res_streams, |sender| sender == node_id, reason);
    }

    /// Ends all incoming streams: no more packets come once the transporter is closed.
    pub(super) fn close_all_streams(&self) {
        let reason = || Error::server("Stream closed, the broker disconnected");
        close(&self.req_streams, |_| true, reason);
        close(&self.res_streams, |_| true, reason);
    }
}

/// Ends the streams of the senders `of` picks.
fn close<T>(
    streams: &Mutex<HashMap<Arc<str>, Inbound<T>>>,
    of: impl Fn(&str) -> bool,
    reason: impl Fn() -> Error,
) {
    let mut streams = lock(streams);
    let gone: Vec<_> = streams
        .iter()
        .filter(|(_, s)| of(&s.sender))
        .map(|(id, _)| id.clone())
        .collect();
    gone.into_iter()
        .filter_map(|id| streams.remove(&id))
        .for_each(|s| s.close(reason()));
}

/// An outgoing stream packet after the opening one.
pub(super) enum Out {
    Chunk(Payload),
    End,
    Fail(Error),
}

/// Sends `stream` as packets numbered from 1, built by `packet`, then the closing one. A message
/// on `cancel` ends it early with an error; dropping the sender of `cancel` does not.
pub(super) async fn pump<T: Serialize>(
    broker: ServiceBroker,
    kind: PacketType,
    target: Arc<str>,
    stream: Stream,
    packet: impl Fn(u64, Out) -> T,
    cancel: Option<oneshot::Receiver<()>>,
) {
    let Some(transit) = broker.transit() else {
        return;
    };
    let max = broker.options().max_chunk_size;
    let mut seq: u64 = 0;
    let mut cancelled = pin!(async move {
        if let Some(cancel) = cancel
            && cancel.await.is_ok()
        {
            return;
        }
        std::future::pending::<()>().await
    });
    loop {
        let next = tokio::select! {
            biased;
            () = &mut cancelled => {
                // The other side still waits for the stream to end.
                let gave_up = Error::new(
                    "Stream cancelled, the other side no longer waits for it",
                    500,
                    "STREAM_CANCELLED",
                );
                let end = packet(seq.saturating_add(1), Out::Fail(gave_up));
                if let Err(err) = transit.publish(kind, Some(&target), &end).await {
                    tracing::debug!(%err, "unable to send the stream error");
                }
                return;
            }
            next = stream.next() => next,
        };
        let (outs, last) = match next {
            Some(Ok(Chunk::Bytes(bytes))) if max > 0 && bytes.len() > max => {
                let parts = bytes.chunks(max);
                (
                    parts
                        .map(|b| Out::Chunk(Chunk::Bytes(b.to_vec()).into_payload()))
                        .collect(),
                    false,
                )
            }
            Some(Ok(chunk)) => (vec![Out::Chunk(chunk.into_payload())], false),
            Some(Err(err)) => (vec![Out::Fail(err)], true),
            None => (vec![Out::End], true),
        };
        for out in outs {
            seq = seq.saturating_add(1);
            if let Err(err) = transit
                .publish(kind, Some(&target), &packet(seq, out))
                .await
            {
                tracing::warn!(%err, "unable to send stream packet");
                // Tell the other side, which waits for this number, or it times out.
                let lost = Error::new(
                    format!("Unable to send stream packet: {err}"),
                    500,
                    "STREAM_SEND_FAILED",
                );
                let failed = packet(seq, Out::Fail(lost));
                if let Err(err) = transit.publish(kind, Some(&target), &failed).await {
                    tracing::warn!(%err, "unable to send the stream error");
                }
                return;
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
        p.params = Payload::default();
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
