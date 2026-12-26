// Ported from moleculerjs/moleculer src/transporters/tcp/tcp-writer.js

use std::{
    collections::HashMap,
    io,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use moleculer_rs_core::{Cluster, ClusterNode, json};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{
        TcpStream,
        tcp::{OwnedReadHalf, OwnedWriteHalf},
    },
    sync::Mutex as AsyncMutex,
    task::JoinHandle,
};

use crate::{
    frame::{self, Kind},
    socket,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// How long `close` waits, over all connections, for the packets being written.
const CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// The least time a peer gets to take a packet before its connection counts as dead.
const MIN_WRITE_TIMEOUT: Duration = Duration::from_secs(10);

/// Where to reach a node: last seen address, host name (unless `use_hostname` is off), then
/// first IP.
pub(crate) fn node_address(node: &ClusterNode, use_hostname: bool) -> Option<String> {
    node.udp_address
        .clone()
        .or_else(|| Some(node.hostname.clone()).filter(|h| use_hostname && !h.is_empty()))
        .or_else(|| node.ip_list.first().cloned())
}

struct Conn {
    id: u64,
    half: OwnedWriteHalf,
    monitor: JoinHandle<()>,
    /// Set while a packet is written; still set at the next send, the caller gave up half way.
    writing: bool,
}

impl Drop for Conn {
    fn drop(&mut self) {
        self.monitor.abort();
    }
}

#[derive(Default)]
struct Slot {
    conn: AsyncMutex<Option<Conn>>,
    last_used: AtomicU64,
    /// Failed connection attempts.
    failures: AtomicU64,
    /// A gossip request (0) or response (1) is waiting or being sent.
    gossip_pending: [AtomicBool; 2],
}

/// Outgoing connections, one per node.
pub(crate) struct Writer {
    cluster: Cluster,
    max_connections: usize,
    use_hostname: bool,
    write_timeout: Duration,
    slots: Mutex<HashMap<Arc<str>, Arc<Slot>>>,
    next_id: AtomicU64,
    epoch: Instant,
    closed: AtomicBool,
}

impl Writer {
    pub fn new(cluster: Cluster, max_connections: usize, use_hostname: bool) -> Self {
        // A peer that does not read for a whole heartbeat timeout is gone.
        let write_timeout = cluster.heartbeat_times().1.max(MIN_WRITE_TIMEOUT);
        Self {
            cluster,
            max_connections,
            use_hostname,
            write_timeout,
            slots: Mutex::default(),
            next_id: AtomicU64::new(1),
            epoch: Instant::now(),
            closed: AtomicBool::new(false),
        }
    }

    fn now(&self) -> u64 {
        self.epoch.elapsed().as_millis() as u64
    }

    fn slot(&self, node_id: &str) -> Arc<Slot> {
        let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
        slots.entry(node_id.into()).or_default().clone()
    }

    /// Whether an outgoing connection to the node is open. It stays open only while the peer
    /// takes writes and keep-alive probes, and a closed one marks the node as disconnected.
    pub fn is_connected(&self, node_id: &str) -> bool {
        let slot = {
            let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
            slots.get(node_id).cloned()
        };
        // A busy slot is being written to, or opened.
        slot.is_some_and(|s| s.conn.try_lock().map_or(true, |conn| conn.is_some()))
    }

    /// Sends a gossip packet, unless one of its kind already waits for this node: a node that
    /// takes seconds to fail must not pile up one send per gossip period.
    pub async fn send_gossip(&self, node_id: &str, kind: Kind, payload: &[u8]) -> io::Result<()> {
        let slot = self.slot(node_id);
        let pending = &slot.gossip_pending[usize::from(kind == Kind::GossipRes)];
        if pending.swap(true, Ordering::Relaxed) {
            return Ok(());
        }
        let sent = self.send(node_id, kind, payload).await;
        pending.store(false, Ordering::Relaxed);
        sent
    }

    /// Sends a packet, connecting first if needed. A failure marks the node as disconnected.
    pub async fn send(&self, node_id: &str, kind: Kind, payload: &[u8]) -> io::Result<()> {
        let slot = self.slot(node_id);
        let failures = slot.failures.load(Ordering::Relaxed);
        let mut guard = slot.conn.lock().await;
        // Queued or late senders must not reconnect, nor hold up `close`.
        if self.closed.load(Ordering::SeqCst) {
            return Err(io::ErrorKind::NotConnected.into());
        }
        // A cancelled send left half a packet on the wire: the peer could not tell where the
        // next one starts, so the connection is dropped and opened again.
        if guard.as_ref().is_some_and(|conn| conn.writing) {
            *guard = None;
        }
        let fresh = guard.is_none();
        // An attempt failed while this packet waited for it: another one would only make the
        // senders behind it wait a connect timeout each.
        if fresh && slot.failures.load(Ordering::Relaxed) != failures {
            return Err(io::Error::new(
                io::ErrorKind::NotConnected,
                format!("unable to connect to node '{node_id}'"),
            ));
        }
        if fresh {
            match self.connect(node_id, &slot).await {
                Ok(conn) => *guard = Some(conn),
                Err(err) => {
                    slot.failures.fetch_add(1, Ordering::Relaxed);
                    drop(guard);
                    self.cluster.disconnected(node_id);
                    return Err(err);
                }
            }
        }
        if !kind.is_gossip() {
            slot.last_used.store(self.now(), Ordering::Relaxed);
        }
        let conn = guard.as_mut().expect("connected above");
        let packet = frame::encode(kind, payload)?;
        conn.writing = true;
        let written = conn.half.write_all(&packet);
        let written = match tokio::time::timeout(self.write_timeout, written).await {
            Ok(result) => result,
            Err(_) => Err(io::ErrorKind::TimedOut.into()),
        };
        conn.writing = false;
        if let Err(err) = written {
            *guard = None;
            drop(guard);
            self.cluster.disconnected(node_id);
            return Err(err);
        }
        // `close` gave up waiting for this write.
        if self.closed.load(Ordering::SeqCst) {
            *guard = None;
        }
        drop(guard);
        if fresh {
            self.manage_connections().await;
        }
        Ok(())
    }

    async fn connect(&self, node_id: &str, slot: &Arc<Slot>) -> io::Result<Conn> {
        let node = self.cluster.node(node_id);
        let (host, port) = node
            .as_ref()
            .and_then(|n| Some((node_address(n, self.use_hostname)?, n.port?)))
            .ok_or_else(|| io::Error::other(format!("missing address of node '{node_id}'")))?;
        let stream =
            tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect((host.as_str(), port)))
                .await
                .map_err(|_| io::ErrorKind::TimedOut)??;
        socket::tune(&stream);
        let (read, mut half) = stream.into_split();
        // Tell the peer who we are before anything else (racing problem).
        half.write_all(&frame::encode(Kind::GossipHello, &self.hello()?)?)
            .await?;
        let id = self.next_id.fetch_add(1, Ordering::Relaxed);
        slot.last_used.store(self.now(), Ordering::Relaxed);
        let monitor = self.monitor(id, node_id, slot.clone(), read);
        Ok(Conn {
            id,
            half,
            monitor,
            writing: false,
        })
    }

    fn hello(&self) -> io::Result<Vec<u8>> {
        let local = self.cluster.node(&self.cluster.node_id());
        let host = local
            .as_ref()
            .and_then(|n| node_address(n, self.use_hostname));
        let port = local.and_then(|n| n.port);
        let payload = json!({ "host": host, "port": port });
        let map = payload.as_object().cloned().unwrap_or_default();
        self.cluster.encode(map).map_err(io::Error::other)
    }

    /// The peer never writes on this connection: reading only detects that it closed.
    fn monitor(
        &self,
        id: u64,
        node_id: &str,
        slot: Arc<Slot>,
        mut read: OwnedReadHalf,
    ) -> JoinHandle<()> {
        let (cluster, node_id) = (self.cluster.clone(), node_id.to_owned());
        tokio::spawn(async move {
            let mut buf = [0u8; 64];
            while matches!(read.read(&mut buf).await, Ok(n) if n > 0) {}
            let mut guard = slot.conn.lock().await;
            if guard.as_ref().is_some_and(|c| c.id == id) {
                cluster.disconnected(&node_id);
                *guard = None;
            }
        })
    }

    /// Closes the least recently used connections above the limit.
    async fn manage_connections(&self) {
        let slots: Vec<_> = {
            let slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
            slots.values().cloned().collect()
        };
        let mut live: Vec<_> = slots
            .into_iter()
            .filter(|s| s.conn.try_lock().map_or(true, |c| c.is_some()))
            .map(|s| (s.last_used.load(Ordering::Relaxed), s))
            .collect();
        let count = live.len().saturating_sub(self.max_connections);
        live.sort_by_key(|(used, _)| *used);
        for (_, slot) in live.into_iter().take(count) {
            if let Ok(mut conn) = slot.conn.try_lock() {
                *conn = None;
            }
        }
    }

    /// Closes every connection. One that is still being written to after `CLOSE_TIMEOUT` is
    /// closed by its sender.
    pub async fn close(&self) {
        self.closed.store(true, Ordering::SeqCst);
        let slots: Vec<_> = {
            let mut slots = self.slots.lock().unwrap_or_else(|e| e.into_inner());
            slots.drain().map(|(_, slot)| slot).collect()
        };
        let deadline = tokio::time::Instant::now() + CLOSE_TIMEOUT;
        for slot in slots {
            if let Ok(mut conn) = tokio::time::timeout_at(deadline, slot.conn.lock()).await {
                conn.take();
            }
        }
    }
}
