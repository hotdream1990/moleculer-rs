// Ported from moleculerjs/moleculer src/transit.js (requests, responses, ping)

use std::{
    cell::Cell,
    future::Future,
    panic::{self, AssertUnwindSafe},
    pin::Pin,
    sync::{Arc, atomic::Ordering},
    task::{Context as TaskContext, Waker},
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};
use tokio::sync::oneshot;

use super::{Pending, Transit, lock, spawn_logged, streams};
use crate::{
    ActionHandler, BoxFuture, Context, Error, Meta, Result, ServiceBroker, Visibility,
    dispatch::{CatchPanic, panicked},
    packets::{PacketType, PingPacket, RequestPacket, ResponsePacket},
    registry::ActionEndpoint,
    stream::Stream,
    tracker::Running,
};

/// Handler of every remote action endpoint: sends `REQ` now and waits for `RES`.
pub(crate) fn remote_handler() -> ActionHandler {
    Arc::new(|ctx: Context| {
        let broker = ctx.broker.clone();
        match broker.send_request(ctx) {
            Ok(waiting) => Box::pin(waiting),
            Err(err) => Box::pin(async move { Err(err) }),
        }
    })
}

/// Removes the pending request when the call ends, including on timeout.
struct PendingGuard {
    broker: ServiceBroker,
    id: Arc<str>,
    /// Stops the task sending the request stream. A call that ends before a successful answer
    /// (timeout, error, dropped) does, so it does not go on sending.
    pump: Option<oneshot::Sender<()>>,
    /// That task, until the `REQ` is out.
    unsent: Option<(BoxFuture<()>, oneshot::Sender<()>)>,
}

impl Drop for PendingGuard {
    fn drop(&mut self) {
        if let Some(cancel) = self.pump.take() {
            let _ = cancel.send(());
        }
        // Dropped while the `REQ` was being sent: it may still arrive, and whoever got it
        // waits for its stream to end.
        if let Some((pump, cancel)) = self.unsent.take()
            && let Ok(runtime) = tokio::runtime::Handle::try_current()
        {
            let _ = cancel.send(());
            runtime.spawn(pump);
        }
        if let Some(transit) = self.broker.transit() {
            lock(&transit.pending).remove(&self.id);
        }
    }
}

impl Pending {
    /// A request sent to a node is answered by that node only; one left to the balancer, which
    /// picks the node, by any.
    pub(super) fn expects(&self, sender: &str) -> bool {
        self.node_id.is_empty() || *self.node_id == *sender
    }
}

impl Transit {
    pub(super) fn resolve(&self, packet: ResponsePacket) {
        let Some(answer) = self.response_stream(packet) else {
            return;
        };
        let waiting = {
            let mut pending = lock(&self.pending);
            match pending.remove(&answer.0.id) {
                // A RES from another node than the one asked is a stray or a forgery.
                Some(waiting) if !waiting.expects(&answer.0.sender) => {
                    tracing::debug!(node = %answer.0.sender, "response dropped, it is from another node");
                    pending.insert(answer.0.id.clone(), waiting);
                    None
                }
                found => found,
            }
        };
        if let Some(pending) = waiting {
            let _ = pending.tx.send(answer);
        } else if let Some(registry) = self.metrics.get() {
            // Moleculer counts a response nobody waits for any more.
            registry.core().transit.orphan_response();
        }
    }

    /// Whether the node is known to be gone; `false` for the balancer's empty node ID.
    pub(super) fn has_left(&self, node_id: &str) -> bool {
        !node_id.is_empty() && lock(&self.nodes).get(node_id).is_some_and(|n| !n.available)
    }

    /// The cancel signal of a streamed answer to `reader`.
    fn watch_reader(&self, broker: &ServiceBroker, reader: &Arc<str>) -> oneshot::Receiver<()> {
        let (cancel, cancelled) = oneshot::channel();
        let mut pumps = lock(&self.res_pumps);
        // Both checked under the lock, so this or a `cancel_*pumps` sees what happens now.
        if !self.connected.load(Ordering::Acquire) {
            let _ = cancel.send(());
            return cancelled;
        }
        let of_reader = pumps.entry(reader.clone()).or_default();
        // A pump that has ended dropped its receiver.
        of_reader.retain(|c| !c.is_closed());
        of_reader.push(cancel);
        if self.has_left(reader) {
            // It may only be late with its heartbeat: it asked for this. It gets the time to
            // show up again.
            let grace = broker.options().heartbeat_timeout;
            let (broker, reader) = (Arc::downgrade(&broker.0), reader.clone());
            tokio::spawn(async move {
                tokio::time::sleep(grace).await;
                let Some(broker) = broker.upgrade().map(ServiceBroker) else {
                    return;
                };
                if let Some(transit) = broker.transit().filter(|t| t.has_left(&reader)) {
                    transit.cancel_pumps(&reader);
                }
            });
        }
        cancelled
    }

    /// Stops sending the streamed answers nobody reads any more.
    pub(super) fn cancel_pumps(&self, node_id: &str) {
        for cancel in lock(&self.res_pumps).remove(node_id).into_iter().flatten() {
            let _ = cancel.send(());
        }
    }

    /// Stops sending every streamed answer: nothing leaves a closed transporter.
    pub(super) fn cancel_all_pumps(&self) {
        for cancel in lock(&self.res_pumps).drain().flat_map(|(_, of)| of) {
            let _ = cancel.send(());
        }
    }

    /// Fails the calls waiting on a node that left.
    pub(super) fn reject_pending(&self, node_id: &str) {
        lock(&self.pending).retain(|_, p| &*p.node_id != node_id);
    }
}

impl ServiceBroker {
    /// A protected action is only for this node: other nodes do not see it in discovery, and
    /// one that names it anyway gets the error of an action that does not exist. A request under
    /// this node's own ID is its own only while the node waits for the answer.
    fn is_hidden(&self, visibility: &Visibility, sender: &str, id: &str) -> bool {
        let sent_here = || {
            sender == self.node_id()
                && self
                    .transit()
                    .is_some_and(|t| lock(&t.pending).contains_key(id))
        };
        *visibility == Visibility::Protected && !sent_here()
    }

    /// Encodes and registers the request right away; the returned future only holds what the
    /// answer needs, so it stays small.
    fn send_request(self, ctx: Context) -> Result<impl Future<Output = Result<Value>> + Send> {
        let transit = self
            .transit()
            .ok_or_else(|| Error::server("no transporter"))?;
        let action = ctx.action.clone().unwrap_or_else(|| "".into());
        let node_id = ctx.node_id.clone();
        let meta = ctx.meta.clone();
        let regenerate = self.0.error_regenerator.clone();
        // Protocol version 4 has no headers.
        let mut headers = match transit.v4 {
            true => Map::new(),
            false => ctx.meta.headers(),
        };
        let mut wire_meta = meta.to_map();
        let v4 = transit.v4;
        if v4 {
            // A marker left in the meta by an earlier stream must not mark this call's.
            streams::remove_marker(&mut wire_meta);
        }
        let (stream, seq) = match &ctx.stream {
            Some(s) if transit.v4 => streams::open(&mut wire_meta, s),
            Some(s) => streams::open(&mut headers, s),
            None => (None, None),
        };
        let packet = RequestPacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            id: ctx.id.clone(),
            action: action.clone(),
            params: ctx.params.into(),
            meta: wire_meta,
            headers,
            // Moleculer always sends a number, 0 for no timeout.
            timeout: Some(ctx.timeout.map_or(0.0, |t| t.as_secs_f64() * 1000.0)),
            level: ctx.level,
            tracing: ctx.tracing,
            parent_id: ctx.parent_id,
            request_id: Some(ctx.request_id),
            caller: ctx.caller,
            stream,
            seq,
        };
        // No node: the transporter hands it to one member of the action's queue.
        let sent = match &*node_id {
            "" => transit.send_on(
                transit.balanced_topic(PacketType::Request, &action),
                PacketType::Request,
                &packet,
            )?,
            node => transit.send(PacketType::Request, Some(node), &packet)?,
        };
        let pump: Option<(BoxFuture<()>, oneshot::Sender<()>)> = ctx.stream.map(|out| {
            let (cancel, cancelled) = oneshot::channel();
            let chunk = streams::request_chunk(&packet, transit.v4);
            let pump = streams::pump(
                self.clone(),
                PacketType::Request,
                node_id.clone(),
                out,
                chunk,
                Some(cancelled),
            );
            (Box::pin(pump) as BoxFuture<()>, cancel)
        });
        let (tx, rx) = oneshot::channel();
        let pending = Pending {
            node_id: node_id.clone(),
            tx,
        };
        // As Moleculer's `transit.maxQueueSize`: the packet is only sent once awaited, so a
        // request refused here never leaves.
        {
            let mut waiting = lock(&transit.pending);
            let limit = self.0.options.max_queue_size;
            if limit > 0 && waiting.len() >= limit {
                let data = json!({
                    "action": action,
                    "nodeID": self.node_id(),
                    "size": waiting.len(),
                    "limit": limit,
                });
                return Err(Error::queue_is_full(data));
            }
            waiting.insert(ctx.id.clone(), pending);
        }
        // The node may have left since its endpoint was picked, with `reject_pending` already
        // run. Checked after the insert, so one of the two always sees the request.
        if transit.has_left(&node_id) {
            lock(&transit.pending).remove(&ctx.id);
            return Err(Error::request_rejected(&action, &node_id));
        }
        // Likewise for a disconnect, which drops the waiting requests.
        if !transit.connected.load(Ordering::Acquire) {
            lock(&transit.pending).remove(&ctx.id);
            return Err(Error::broker_disconnected());
        }
        let guard = PendingGuard {
            broker: self,
            id: ctx.id,
            pump: None,
            unsent: pump,
        };
        Ok(async move {
            let mut guard = guard;
            if let Err(err) = sent.await {
                // It did not leave, so there is no stream to end.
                guard.unsent = None;
                return Err(err);
            }
            guard.pump = guard.unsent.take().map(|(pump, cancel)| {
                tokio::spawn(pump);
                cancel
            });
            let (res, stream) = rx
                .await
                .map_err(|_| Error::request_rejected(&action, &node_id))?;
            // Answered; the handler may still read the stream, so it goes on. After an error
            // nothing reads it, and dropping the guard stops it.
            if res.success {
                guard.pump = None;
            }
            if let Some(stream) = stream {
                meta.set_reply(stream);
            }
            let mut res_meta = res.meta;
            if v4 {
                streams::remove_marker(&mut res_meta);
            }
            meta.extend(res_meta);
            if res.success {
                return Ok(res.data.into_json());
            }
            let mut err = res
                .error
                .unwrap_or_else(|| Error::server("Missing error in response"));
            err.node_id.get_or_insert_with(|| res.sender.to_string());
            match &regenerate {
                Some(rebuild) => Err(rebuild(err)),
                None => Err(err),
            }
        })
    }

    /// Starts the handler of an incoming request now, as Moleculer does, and spawns only the
    /// wait for its answer. `done` is dropped once the answer is sent.
    pub(super) fn handle_request(
        &self,
        p: RequestPacket,
        stream: Option<Stream>,
        done: Option<oneshot::Sender<()>>,
    ) {
        let (id, sender) = (p.id.clone(), p.sender.clone());
        let mut wire_meta = p.meta;
        if stream.is_some() {
            streams::remove_marker(&mut wire_meta);
        }
        let meta = Meta::from_map(wire_meta);
        meta.set_headers(streams::without_markers(p.headers));
        let local = match self.0.stopping.load(Ordering::Acquire) {
            true => {
                tracing::warn!(action = %p.action, node = %sender, "request dropped, broker is stopping");
                Err(Error::service_not_available(
                    &p.action,
                    Some(self.node_id()),
                ))
            }
            false => self
                .registry()
                .local_action(&p.action, self.node_id())
                .and_then(
                    |ep| match self.is_hidden(&ep.def.visibility, &sender, &p.id) {
                        true => Err(Error::service_not_found(&p.action, Some(self.node_id()))),
                        false => Ok(ep),
                    },
                ),
        };
        let mut endpoint = None;
        let answer: BoxFuture<Result<Value>> = match local {
            Ok(ep) => {
                let ctx = Context {
                    id: p.id.clone(),
                    broker: self.clone(),
                    node_id: sender.clone(),
                    action: Some(ep.def.name.clone()),
                    event: None,
                    service: Some(ep.def.service.clone()),
                    params: p.params.into_json(),
                    meta: meta.clone(),
                    level: p.level.max(1),
                    request_id: p.request_id.unwrap_or(p.id),
                    parent_id: p.parent_id,
                    caller: p.caller,
                    tracing: p.tracing,
                    span: None,
                    // The caller's timeout wins, and its 0 means none, as in Moleculer; only a
                    // request without one gets this node's action or broker timeout.
                    timeout: p
                        .timeout
                        .and_then(|ms| Duration::try_from_secs_f64(ms.max(0.0) / 1000.0).ok()),
                    stream,
                    deadline: None,
                };
                // The handler starts now, in the transporter's task: its panic must not end it.
                let started = panic::catch_unwind(AssertUnwindSafe(|| (ep.handler)(ctx)));
                endpoint = Some(ep);
                match started {
                    Ok(answer) => answer,
                    Err(payload) => {
                        let err = panicked(payload);
                        Box::pin(async move { Err(err) })
                    }
                }
            }
            Err(err) => Box::pin(async move { Err(err) }),
        };
        let broker = self.clone();
        let answering = self.0.tracker.as_ref().map(|t| t.answering());
        spawn_after_first_poll(endpoint.as_deref(), async move {
            // As a throw does in Moleculer, a panic answers with an error instead of leaving
            // the caller to wait for its timeout.
            let result = match CatchPanic(answer).await {
                Ok(result) => result,
                Err(payload) => Err(panicked(payload)),
            };
            let sent = broker.respond(id, sender, meta, result, (done, answering));
            if let Err(err) = sent.await {
                tracing::warn!(%err, "unable to send response");
            }
        });
    }

    /// Answers a request with an error without running it.
    pub(super) fn refuse_request(&self, p: RequestPacket, err: Error) {
        let answer = self
            .clone()
            .respond(p.id, p.sender, Meta::default(), Err(err), (None, None));
        spawn_logged(answer);
    }

    /// Sends the `RES` of a request, or a streamed answer. `done`, the two marks of a request
    /// still to answer, is dropped after the `RES`, the opening one of a stream, as in
    /// Moleculer.
    async fn respond(
        self,
        id: Arc<str>,
        sender: Arc<str>,
        meta: Meta,
        result: Result<Value>,
        done: (Option<oneshot::Sender<()>>, Option<Running>),
    ) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        let (success, data, error) = match result {
            Ok(data) => (true, data, None),
            Err(mut err) => {
                err.node_id.get_or_insert_with(|| self.node_id().to_owned());
                (false, Value::Null, Some(err))
            }
        };
        let mut packet = ResponsePacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            id,
            success,
            data: data.into(),
            error,
            meta: meta.to_map(),
            headers: match transit.v4 {
                true => Map::new(),
                false => meta.take_response_headers(),
            },
            stream: None,
            seq: None,
        };
        let Some(out) = meta.take_reply().filter(|_| packet.success) else {
            return transit
                .send(PacketType::Response, Some(&sender), &packet)?
                .await;
        };
        // Streamed answer: an opening packet, then the chunks. Boxed to keep the common path small.
        let marks = if transit.v4 {
            &mut packet.meta
        } else {
            &mut packet.headers
        };
        (packet.stream, packet.seq) = streams::open(marks, &out);
        let opening = transit.send(PacketType::Response, Some(&sender), &packet)?;
        let chunk = streams::response_chunk(&packet);
        let cancel = Some(transit.watch_reader(&self, &sender));
        let pump = streams::pump(
            self.clone(),
            PacketType::Response,
            sender,
            out,
            chunk,
            cancel,
        );
        Box::pin(async move {
            opening.await?;
            drop(done);
            pump.await;
            Ok(())
        })
        .await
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

/// A timed first poll longer than this is slow.
const SLOW_FIRST_POLL: Duration = Duration::from_micros(100);
/// Timed polls in a row that must be slow to mark an action: one can be a preempted thread.
const SLOW_IN_A_ROW: u8 = 4;
/// One first poll in this many, per thread, is timed.
const TIME_EVERY: u32 = 8;

thread_local! {
    static POLLS: Cell<u32> = const { Cell::new(0) };
}

/// Runs `work` up to its first wait on the caller and spawns it only if it is still pending.
/// An answer that is ready at once then costs no task and no wake-up of another worker.
/// The noop waker is safe: a spawned task is polled again from the start, which finds whatever
/// became ready since.
///
/// A handler that computes for long before its first wait would hold the transporter's task
/// and lose the parallelism of the workers, so some first polls are timed, and a few slow ones
/// in a row make `endpoint` spawn its requests as before.
fn spawn_after_first_poll(
    endpoint: Option<&ActionEndpoint>,
    work: impl Future<Output = ()> + Send + 'static,
) {
    if endpoint.is_some_and(|ep| ep.slow.load(Ordering::Relaxed) >= SLOW_IN_A_ROW) {
        tokio::spawn(work);
        return;
    }
    let timed = POLLS.with(|polls| {
        let n = polls.get().wrapping_add(1);
        polls.set(n);
        n % TIME_EVERY == 0
    });
    let started = timed.then(Instant::now);
    let mut work: Pin<Box<_>> = Box::pin(work);
    let pending = work
        .as_mut()
        .poll(&mut TaskContext::from_waker(Waker::noop()))
        .is_pending();
    if let (Some(ep), Some(started)) = (endpoint, started) {
        let slow = ep.slow.load(Ordering::Relaxed);
        if started.elapsed() > SLOW_FIRST_POLL {
            ep.slow.store(slow + 1, Ordering::Relaxed);
        } else if slow != 0 {
            ep.slow.store(0, Ordering::Relaxed);
        }
    }
    if pending {
        tokio::spawn(work);
    }
}
