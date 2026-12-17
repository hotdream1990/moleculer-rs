// Ported from moleculerjs/moleculer src/registry/discoverers/redis.js

use std::{
    collections::{HashMap, HashSet},
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Incoming, Result, Subscription, Transporter,
};
use redis::aio::MultiplexedConnection;
use serde_json::{Value, json};
use tokio::{sync::Notify, task::JoinHandle};

use crate::{open_client, redis_error};

/// INFO keys live this long, and are written again before (JS: 30 min, refreshed every 20).
const INFO_TTL: Duration = Duration::from_secs(30 * 60);
const INFO_REFRESH: Duration = Duration::from_secs(20 * 60);

/// Wraps a transporter so nodes find each other through keys in Redis instead of DISCOVER,
/// INFO and HEARTBEAT packets, as Moleculer's `registry.discoverer: "Redis"`. Requests and
/// events still go through the wrapped transporter. Every node of the cluster must use it,
/// with the same Redis.
pub struct RedisDiscoverer<T> {
    inner: T,
    url: String,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
    full_check: u32,
    scan_length: usize,
    cluster: Arc<OnceLock<Cluster>>,
    wake: Arc<Notify>,
    task: Arc<Mutex<Option<Running>>>,
}

/// The discovery task, with what `disconnect` needs to clean up.
type Running = (JoinHandle<()>, Keys, MultiplexedConnection);

impl<T> RedisDiscoverer<T> {
    /// Discovers through the Redis at `url`, e.g. `redis://localhost:6379`.
    pub fn new(inner: T, url: impl Into<String>) -> Self {
        Self {
            inner,
            url: url.into(),
            #[cfg(feature = "tls")]
            ca_file: None,
            full_check: 10,
            scan_length: 100,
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

    /// Trusts the PEM certificates in `path` instead of the native roots (`rediss://` only).
    #[cfg(feature = "tls")]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }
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
            self.ca_file.as_deref(),
        );
        let cluster = self.cluster.get().cloned();
        let (wake, full_check, scan_length) =
            (self.wake.clone(), self.full_check, self.scan_length);
        let slot = self.task.clone();
        Box::pin(async move {
            inner.await?;
            let cluster =
                cluster.ok_or_else(|| redis_error("discoverer not attached to a broker"))?;
            let conn = client?
                .get_multiplexed_async_connection()
                .await
                .map_err(redis_error)?;
            let keys = Keys::new(&cluster);
            let (every, timeout) = cluster.heartbeat_times();
            let round = Round {
                conn: conn.clone(),
                cluster,
                keys: keys.clone(),
                full_check,
                scan_length,
                timeout,
                state: State::default(),
            };
            let task = tokio::spawn(round.run(wake, every));
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some((task, keys, conn));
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
            if let Some((task, keys, mut conn)) = running {
                task.abort();
                // As JS `localNodeDisconnected`: remove the INFO key and this instance's beats.
                let beats = scan(&mut conn, &format!("{}*", keys.beat), 100)
                    .await
                    .unwrap_or_default();
                let _: redis::RedisResult<()> = redis::cmd("DEL")
                    .arg(&keys.info)
                    .arg(beats)
                    .query_async(&mut conn)
                    .await;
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
    info_written: Option<Instant>,
    /// Instance hash of each known node, to notice restarts.
    instances: HashMap<String, String>,
}

/// One heartbeat round, as JS `sendHeartbeat` and `collectOnlineNodes`.
struct Round {
    conn: MultiplexedConnection,
    cluster: Cluster,
    keys: Keys,
    full_check: u32,
    scan_length: usize,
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

    async fn once(&mut self) -> Result<()> {
        let mut info = self.cluster.local_info();
        let seq = info["seq"].as_u64().unwrap_or(0);
        let stale = self
            .state
            .info_written
            .is_none_or(|at| at.elapsed() > INFO_REFRESH);
        if seq != self.state.info_seq || stale {
            info["ver"] = "5".into();
            info["sender"] = self.keys.node_id.as_str().into();
            let _: () = redis::cmd("SETEX")
                .arg(&self.keys.info)
                .arg(INFO_TTL.as_secs())
                .arg(info.to_string())
                .query_async(&mut self.conn)
                .await
                .map_err(redis_error)?;
            (self.state.info_seq, self.state.info_written) = (seq, Some(Instant::now()));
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
        let keys = scan(&mut self.conn, &format!("{beat_prefix}*"), self.scan_length).await?;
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
                .and_then(|b| serde_json::from_str::<Value>(&b).ok())
                .and_then(|b| b["cpu"].as_f64());
            self.heartbeat(node, hash, seq.parse().unwrap_or(0), cpu)
                .await;
        }
        for node in gone {
            tracing::info!(node, "node has no heartbeat in Redis any more");
            self.cluster.disconnected(&node);
        }
        Ok(())
    }

    /// As JS `heartbeatReceived`: unknown, offline, changed or restarted nodes are read again.
    async fn heartbeat(&mut self, node: &str, hash: &str, seq: u64, cpu: Option<f64>) {
        let known = self.cluster.node(node);
        let restarted = self.state.instances.get(node).is_some_and(|h| h != hash);
        match known {
            Some(n) if n.available && n.seq == seq && !restarted => {
                self.cluster
                    .heartbeat(node, cpu.unwrap_or(n.cpu), n.cpu_seq + 1);
            }
            _ => {
                let info: Option<String> = redis::cmd("GET")
                    .arg(format!("{}-INFO:{node}", self.keys.prefix))
                    .query_async(&mut self.conn)
                    .await
                    .unwrap_or_default();
                match info.and_then(|i| serde_json::from_str::<Value>(&i).ok()) {
                    Some(info) => {
                        self.cluster.process_info(node, info);
                        self.state
                            .instances
                            .insert(node.to_owned(), hash.to_owned());
                    }
                    None => tracing::warn!(node, "no INFO for node in Redis"),
                }
            }
        }
    }
}

/// Every key matching `pattern`, with `SCAN`.
async fn scan(
    conn: &mut MultiplexedConnection,
    pattern: &str,
    count: usize,
) -> Result<Vec<String>> {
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
