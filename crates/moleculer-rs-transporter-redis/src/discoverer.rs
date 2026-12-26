// Ported from moleculerjs/moleculer src/registry/discoverers/redis.js

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Incoming, Result, Subscription, Transporter,
};
use redis::aio::ConnectionManager;
use serde_json::{Value, json};
use tokio::{sync::Notify, task::JoinHandle};

use crate::{
    open_client,
    publisher::{Conn, Publisher, Source, manager},
    redis_error,
};

/// INFO keys live this long and get the time back every round (JS: 30 min, refreshed every 20 min).
const INFO_TTL: Duration = Duration::from_secs(30 * 60);

const DEFAULT_MAX_PACKET_SIZE: usize = 16 * 1024 * 1024;

/// How long `disconnect` waits for Redis to drop this node's keys.
const CLEAN_TIMEOUT: Duration = Duration::from_secs(3);

/// Wraps a transporter so nodes find each other through keys in Redis instead of DISCOVER,
/// INFO and HEARTBEAT packets, as Moleculer's `registry.discoverer: "Redis"`. Requests and
/// events still go through the wrapped transporter. Every node of the cluster must use it,
/// with the same Redis.
///
/// The discovery Redis is one server (or a proxy in front of several): Redis Cluster is not
/// supported here, unlike the `cluster` option of Moleculer's discoverer.
pub struct RedisDiscoverer<T> {
    inner: T,
    url: String,
    #[cfg(feature = "tls")]
    tls: crate::tls::TlsFiles,
    full_check: u32,
    scan_length: usize,
    max_packet_size: usize,
    cluster: Arc<OnceLock<Cluster>>,
    wake: Arc<Notify>,
    task: Arc<Mutex<Option<Running>>>,
}

impl<T: std::fmt::Debug> std::fmt::Debug for RedisDiscoverer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisDiscoverer")
            .field("inner", &self.inner)
            .field("full_check", &self.full_check)
            .finish_non_exhaustive()
    }
}

/// The discovery task, with what `disconnect` needs to clean up.
type Running = (JoinHandle<()>, Keys, Publisher);

impl<T> RedisDiscoverer<T> {
    /// Discovers through the Redis at `url`, e.g. `redis://localhost:6379`.
    pub fn new(inner: T, url: impl Into<String>) -> Self {
        Self {
            inner,
            url: url.into(),
            #[cfg(feature = "tls")]
            tls: crate::tls::TlsFiles::default(),
            full_check: 10,
            scan_length: 100,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            cluster: Arc::default(),
            wake: Arc::default(),
            task: Arc::default(),
        }
    }

    /// Reads every heartbeat body (CPU usage) once in this many rounds; `0` never (JS `fullCheck`).
    pub fn full_check(mut self, rounds: u32) -> Self {
        self.full_check = rounds;
        self
    }

    /// Keys per `SCAN` step (JS `scanLength`).
    pub fn scan_length(mut self, count: usize) -> Self {
        self.scan_length = count.max(1);
        self
    }

    /// Largest INFO or heartbeat body to read from Redis, in bytes (default 16 MiB, `0` means
    /// no limit). A larger one is ignored. Messages of the wrapped transporter have their own
    /// limit.
    pub fn max_packet_size(mut self, bytes: usize) -> Self {
        self.max_packet_size = bytes;
        self
    }

    #[cfg(feature = "tls")]
    tls_setters!();
}

impl<T: Transporter> Transporter for RedisDiscoverer<T> {
    fn discovery(&self) -> bool {
        true
    }

    fn attach(&self, cluster: Cluster) {
        let _ = self.cluster.set(cluster.clone());
        self.inner.attach(cluster);
    }

    fn balances(&self) -> bool {
        self.inner.balances()
    }

    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        self.inner.subscribe_balanced(subscriptions)
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let inner = self.inner.connect(subscriptions, incoming);
        let client = open_client(
            &self.url,
            #[cfg(feature = "tls")]
            &self.tls,
        );
        let cluster = self.cluster.get().cloned();
        let (wake, full_check, scan_length, max_packet_size) = (
            self.wake.clone(),
            self.full_check,
            self.scan_length,
            self.max_packet_size,
        );
        let slot = self.task.clone();
        Box::pin(async move {
            let cluster =
                cluster.ok_or_else(|| redis_error("discoverer not attached to a broker"))?;
            let (every, timeout) = cluster.heartbeat_times();
            if every.is_zero() {
                return Err(redis_error("the heartbeat interval must be above zero"));
            }
            // Before the transporter: a failed attempt is tried again, and the wrapped
            // transporter must not be connected twice.
            let client = client?;
            let conn = manager(client.clone()).await.map_err(redis_error)?;
            inner.await?;
            let link = Publisher::new(Conn::Single(conn.clone()));
            let keys = Keys::new(&cluster);
            let round = Round {
                conn,
                link: link.clone(),
                cluster,
                keys: keys.clone(),
                full_check,
                scan_length,
                max_packet_size,
                timeout,
                state: State::default(),
            };
            let keeping = link
                .clone()
                .keep_alive(Source::Single(Box::new(client)), || {});
            let task = tokio::spawn(async move {
                tokio::select! {
                    () = round.run(wake, every) => {}
                    () = keeping => {}
                }
            });
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some((task, keys, link));
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        // As the JS discoverer, a broadcast INFO is not sent: it goes to the INFO key now.
        if topic.ends_with(".INFO") && topic.matches('.').count() == 1 {
            self.wake.notify_one();
            return Box::pin(async { Ok(()) });
        }
        self.inner.publish(topic, data)
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let running = self.task.lock().unwrap_or_else(|e| e.into_inner()).take();
        let inner = self.inner.disconnect();
        Box::pin(async move {
            if let Some((task, keys, link)) = running {
                task.abort();
                let Some(mut conn) = link.single() else {
                    return inner.await;
                };
                // As JS `localNodeDisconnected`: remove the INFO key and this instance's beats.
                let clean = async {
                    // The node ID is free text, so its glob characters must match as they are.
                    let pattern = format!("{}*", escape_glob(&keys.beat));
                    let beats = scan(&mut conn, &pattern, 100).await?;
                    redis::cmd("DEL")
                        .arg(&keys.info)
                        .arg(beats)
                        .query_async::<()>(&mut conn)
                        .await
                        .map_err(redis_error)
                };
                match tokio::time::timeout(CLEAN_TIMEOUT, clean).await {
                    Ok(Err(err)) => tracing::warn!(%err, "unable to remove the discovery keys"),
                    Err(_) => tracing::warn!("timed out removing the discovery keys"),
                    Ok(Ok(())) => {}
                }
            }
            inner.await
        })
    }
}

/// Redis key names of this node.
#[derive(Clone)]
struct Keys {
    prefix: String,
    beat: String,
    info: String,
    node_id: String,
}

impl Keys {
    fn new(cluster: &Cluster) -> Self {
        let prefix = match cluster.namespace().as_str() {
            "" => "MOL-DSCVR".to_owned(),
            ns => format!("MOL-{ns}-DSCVR"),
        };
        let node_id = cluster.node_id();
        let instance = cluster.local_info()["instanceID"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let hash: String = instance.chars().take(8).collect();
        Self {
            beat: format!("{prefix}-BEAT:{node_id}|{hash}"),
            info: format!("{prefix}-INFO:{node_id}"),
            prefix,
            node_id,
        }
    }
}

#[derive(Default)]
struct State {
    rounds: u32,
    beat_seq: u64,
    info_seq: u64,
}

/// One heartbeat round, as JS `sendHeartbeat` and `collectOnlineNodes`.
struct Round {
    conn: ConnectionManager,
    /// Where `conn` is taken from each round: a dead one is replaced there.
    link: Publisher,
    cluster: Cluster,
    keys: Keys,
    full_check: u32,
    scan_length: usize,
    max_packet_size: usize,
    timeout: Duration,
    state: State,
}

impl Round {
    async fn run(mut self, wake: Arc<Notify>, every: Duration) {
        let mut tick = tokio::time::interval(every);
        loop {
            tokio::select! {
                _ = tick.tick() => {}
                _ = wake.notified() => {}
            }
            if let Err(err) = self.once().await {
                tracing::warn!(%err, "Redis discoverer round failed");
            }
        }
    }

    /// Whether a body of `size` bytes is over the limit; it is then logged.
    fn too_large(&self, size: usize) -> bool {
        let max = self.max_packet_size;
        let over = max > 0 && size > max;
        if over {
            tracing::warn!(
                size,
                max,
                "Redis discovery value ignored: larger than max_packet_size"
            );
        }
        over
    }

    async fn once(&mut self) -> Result<()> {
        if let Some(conn) = self.link.single() {
            self.conn = conn;
        }
        let mut info = self.cluster.local_info();
        let seq = info["seq"].as_u64().unwrap_or(0);
        // The INFO key is also written again when Redis lost it (a restart without persistence),
        // which EXPIRE tells while it gives the key its time back.
        let kept: bool = redis::cmd("EXPIRE")
            .arg(&self.keys.info)
            .arg(INFO_TTL.as_secs())
            .query_async(&mut self.conn)
            .await
            .map_err(redis_error)?;
        if !kept || seq != self.state.info_seq {
            info["ver"] = "5".into();
            info["sender"] = self.keys.node_id.as_str().into();
            let _: () = redis::cmd("SETEX")
                .arg(&self.keys.info)
                .arg(INFO_TTL.as_secs())
                .arg(info.to_string())
                .query_async(&mut self.conn)
                .await
                .map_err(redis_error)?;
            self.state.info_seq = seq;
        }
        self.beat(seq, &info).await?;
        self.collect().await
    }

    async fn beat(&mut self, seq: u64, info: &Value) -> Result<()> {
        let cpu = self
            .cluster
            .nodes()
            .iter()
            .find(|n| n.local)
            .map_or(0.0, |n| n.cpu);
        let body = json!({ "sender": self.keys.node_id, "ver": "5", "cpu": cpu, "seq": seq, "instanceID": info["instanceID"] });
        let mut pipe = redis::pipe();
        pipe.atomic();
        if seq != self.state.beat_seq {
            pipe.del(format!("{}|{}", self.keys.beat, self.state.beat_seq))
                .ignore();
        }
        let ttl = self.timeout.as_secs().max(1);
        pipe.set_ex(format!("{}|{seq}", self.keys.beat), body.to_string(), ttl)
            .ignore();
        let _: () = pipe
            .query_async(&mut self.conn)
            .await
            .map_err(redis_error)?;
        self.state.beat_seq = seq;
        Ok(())
    }

    async fn collect(&mut self) -> Result<()> {
        let beat_prefix = format!("{}-BEAT:", self.keys.prefix);
        let pattern = format!("{}*", escape_glob(&beat_prefix));
        let keys = scan(&mut self.conn, &pattern, self.scan_length).await?;
        self.state.rounds += 1;
        let full = self.full_check > 0 && self.state.rounds.is_multiple_of(self.full_check);
        let bodies: Vec<Option<String>> = match full && !keys.is_empty() {
            true => redis::cmd("MGET")
                .arg(&keys)
                .query_async(&mut self.conn)
                .await
                .map_err(redis_error)?,
            false => vec![None; keys.len()],
        };
        let mut gone: HashSet<String> = self
            .cluster
            .nodes()
            .into_iter()
            .filter(|n| n.available && !n.local)
            .map(|n| n.id.to_string())
            .collect();
        for (key, body) in keys.iter().zip(bodies) {
            let mut parts = key
                .strip_prefix(&beat_prefix)
                .unwrap_or_default()
                .split('|');
            let (Some(node), Some(hash), Some(seq)) = (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            if node == self.keys.node_id {
                continue;
            }
            gone.remove(node);
            let cpu = body
                .filter(|b| !self.too_large(b.len()))
                .and_then(|b| serde_json::from_str::<Value>(&b).ok())
                .and_then(|b| b["cpu"].as_f64());
            self.heartbeat(node, hash, seq.parse().unwrap_or(0), cpu)
                .await;
        }
        for node in gone {
            tracing::info!(node, "node has no heartbeat in Redis any more");
            self.cluster.disconnected_unexpectedly(&node);
        }
        Ok(())
    }

    /// As JS `heartbeatReceived`: unknown, offline, changed or restarted nodes are read again.
    async fn heartbeat(&mut self, node: &str, hash: &str, seq: u64, cpu: Option<f64>) {
        if !self.cluster.beat(node, hash, seq, cpu) {
            return;
        }
        let key = format!("{}-INFO:{node}", self.keys.prefix);
        // One byte past the limit is enough to tell, and keeps a huge value out of memory.
        let max = self.max_packet_size;
        let mut read = redis::cmd(if max == 0 { "GET" } else { "GETRANGE" });
        read.arg(key);
        if max > 0 {
            read.arg(0).arg(max);
        }
        let info: Option<String> = read.query_async(&mut self.conn).await.unwrap_or_default();
        match info
            .filter(|i| !self.too_large(i.len()))
            .and_then(|i| serde_json::from_str::<Value>(&i).ok())
        {
            Some(info) => self.cluster.process_info(node, info),
            None => tracing::warn!(node, "no INFO for node in Redis"),
        }
    }
}

/// `text` as a `MATCH` pattern that only matches itself.
fn escape_glob(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for c in text.chars() {
        if matches!(c, '*' | '?' | '[' | ']' | '\\') {
            out.push('\\');
        }
        out.push(c);
    }
    out
}

/// Every key matching `pattern`, with `SCAN`.
async fn scan(conn: &mut ConnectionManager, pattern: &str, count: usize) -> Result<Vec<String>> {
    let (mut cursor, mut keys) = (0u64, Vec::new());
    loop {
        let (next, batch): (u64, Vec<String>) = redis::cmd("SCAN")
            .arg(cursor)
            .arg("MATCH")
            .arg(pattern)
            .arg("COUNT")
            .arg(count)
            .query_async(conn)
            .await
            .map_err(redis_error)?;
        keys.extend(batch);
        if next == 0 {
            return Ok(keys);
        }
        cursor = next;
    }
}
