//! Redis cacher for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! It is a crate of its own: add `moleculer-rs-cacher-redis` next to `moleculer-rs`.

// Ported from moleculerjs/moleculer src/cachers/redis.js

mod state;

use std::{
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use moleculer_rs_core::{
    BoxFuture, Cacher, Error, Keygen, Result, Serializer, ServiceBroker, Unlock, Value,
    metrics::{CacherMetrics, CacherTimer},
};
use redis::{
    Client, Cmd, RedisFuture, RedisResult,
    aio::{ConnectionLike, ConnectionManager, ConnectionManagerConfig},
    cluster::ClusterClient,
    cluster_async::ClusterConnection,
    cluster_routing::{RoutingInfo, SingleNodeRoutingInfo},
    cmd,
};
use state::State;
use tokio::sync::watch;

const SCAN_COUNT: usize = 100;
const LOCK_TTL: Duration = Duration::from_secs(15);
const LOCK_POLL: Duration = Duration::from_millis(50);
const RECONNECT_RETRIES: usize = 2;
const RECONNECT_MAX_DELAY: Duration = Duration::from_millis(500);
const RESPONSE_TIMEOUT: Duration = Duration::from_secs(5);
/// Deletes the lock only if it still holds our token.
const UNLOCK: &str = "if redis.call('get', KEYS[1]) == ARGV[1] then return redis.call('del', KEYS[1]) else return 0 end";

/// Cache in Redis. Values are stored as JSON (see [`serializer`](Self::serializer)), keys get
/// the prefix `MOL-<namespace>-`, so Moleculer nodes with the same namespace share the cache.
///
/// After a connection error actions run without the cache, as in Moleculer, until Redis
/// answers again. A `$cacher.error` event is broadcast locally then. The same happens when a
/// call is cancelled (e.g. by the request timeout) while waiting for Redis and Redis does not
/// answer a `PING` within a second.
#[derive(Clone)]
pub struct RedisCacher {
    conn: Conn,
    prefix: Arc<OnceLock<String>>,
    metrics: Arc<OnceLock<CacherMetrics>>,
    state: Arc<State>,
    custom_prefix: Option<String>,
    ttl: Option<Duration>,
    max_params_length: Option<usize>,
    keygen: Option<Keygen>,
    serializer: Serializer,
    ping_interval: Option<Duration>,
}

impl std::fmt::Debug for RedisCacher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisCacher")
            .field("prefix", &self.custom_prefix)
            .field("ttl", &self.ttl)
            .finish_non_exhaustive()
    }
}

impl RedisCacher {
    /// Connects to Redis, e.g. `redis://127.0.0.1:6379`. Reconnects by itself later.
    pub async fn connect(url: &str) -> Result<Self> {
        let client = Client::open(url).map_err(fail)?;
        let conn = ConnectionManager::new_with_config(client, manager_config());
        let conn = conn.await.map_err(fail)?;
        Ok(Self::with_conn(Conn::Single(conn)))
    }

    /// Like [`connect`](Self::connect), but connects on first use, so it needs no `await`
    /// (e.g. in `BrokerBuilder::from_env`). A Redis that is down then counts as a lost
    /// connection: actions run without the cache until it answers.
    pub fn lazy(url: &str) -> Result<Self> {
        let client = Client::open(url).map_err(fail)?;
        let lazy = Lazy {
            client,
            manager: OnceLock::new(),
            attempt: Mutex::default(),
        };
        Ok(Self::with_conn(Conn::Lazy(Arc::new(lazy))))
    }

    /// Connects to a Redis Cluster, as Moleculer's `cluster: { nodes }`. `nodes` are URLs of
    /// cluster nodes (any subset); the rest is found through them. `clean` scans every master node.
    pub async fn cluster(nodes: impl IntoIterator<Item = impl Into<String>>) -> Result<Self> {
        let nodes: Vec<String> = nodes.into_iter().map(Into::into).collect();
        if nodes.is_empty() {
            return Err(Error::server(
                "Redis cacher: There is no 'nodes' configuration for cluster.",
            ));
        }
        let client = ClusterClient::new(nodes).map_err(fail)?;
        let conn = client.get_async_connection().await.map_err(fail)?;
        Ok(Self::with_conn(Conn::Cluster(conn)))
    }

    fn with_conn(conn: Conn) -> Self {
        let state = State::new(conn.clone());
        Self {
            conn,
            prefix: Default::default(),
            metrics: Default::default(),
            state,
            custom_prefix: None,
            ttl: None,
            max_params_length: None,
            keygen: None,
            serializer: Serializer::Json,
            ping_interval: None,
        }
    }

    /// Sets the default time to live. Default: no expiry, as in Moleculer, so entries stay in
    /// Redis until they are cleaned, and a service whose cached actions take many different
    /// parameters should set one.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// Replaces `MOL-<namespace>` as key prefix; `-` is appended. An empty prefix changes nothing.
    pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
        self.custom_prefix = Some(prefix.into()).filter(|p| !p.is_empty());
        self
    }

    /// Cuts keys longer than this and ends them with a hash. See [`Cacher::max_params_length`].
    pub fn max_params_length(mut self, len: usize) -> Self {
        self.max_params_length = Some(len);
        self
    }

    /// Replaces the default key generator of every action.
    pub fn keygen(mut self, keygen: Keygen) -> Self {
        self.keygen = Some(keygen);
        self
    }

    /// Wire format of the cached values, `serializer` in Moleculer. Default: JSON. Nodes that
    /// share the cache must use the same one.
    pub fn serializer(mut self, serializer: Serializer) -> Self {
        self.serializer = serializer;
        self
    }

    /// Pings Redis this often once the broker has started and marks the cacher connected or
    /// not by the answer (`pingInterval`). Default: off.
    pub fn ping_interval(mut self, interval: Duration) -> Self {
        self.ping_interval = Some(interval);
        self
    }

    /// One `SET NX PX` attempt; the unlock handle is `None` if the lock is held.
    async fn acquire(&self, key: &str, ttl: Option<Duration>) -> Result<Option<Unlock>> {
        let key = format!("{}{key}-lock", self.prefix_str());
        let token = format!("{:x}", fastrand::u128(..));
        let ttl = ttl.unwrap_or(LOCK_TTL).as_millis().max(1) as u64;
        let mut conn = self.conn.clone();
        let mut set = cmd("SET");
        set.arg(&key).arg(&token).arg("NX").arg("PX").arg(ttl);
        // Armed before the command is sent: a call cancelled while it waits may have the lock.
        let mut held = Held(Some((key, token, self.conn.clone())));
        let pending = self.state.pending();
        let set = set.query_async::<Option<String>>(&mut conn).await;
        pending.answered();
        if set.map_err(|e| self.state.failed(e, &conn))?.is_none() {
            held.0 = None;
            return Ok(None);
        }
        Ok(Some(Unlock::new(move || drop(held))))
    }

    fn prefix_str(&self) -> String {
        self.prefix.get().cloned().unwrap_or_else(|| "MOL-".into())
    }
}

impl Cacher for RedisCacher {
    fn init(&self, namespace: &str) {
        let prefix = match (&self.custom_prefix, namespace) {
            (Some(p), _) => format!("{p}-"),
            (None, "") => "MOL-".into(),
            (None, ns) => format!("MOL-{ns}-"),
        };
        let _ = self.prefix.set(prefix);
    }

    fn set_metrics(&self, metrics: CacherMetrics) {
        let _ = self.metrics.set(metrics);
    }

    fn start(&self, broker: &ServiceBroker) {
        self.state
            .start(broker, self.ping_interval, self.conn.clone());
    }

    fn close(&self) -> BoxFuture<Result<()>> {
        let (state, conn) = (self.state.clone(), self.conn.clone());
        Box::pin(async move {
            state.close(conn).await;
            Ok(())
        })
    }

    fn connected(&self) -> bool {
        self.state.is_connected()
    }

    fn max_params_length(&self) -> Option<usize> {
        self.max_params_length
    }

    fn keygen(&self) -> Option<Keygen> {
        self.keygen.clone()
    }

    fn get_with_ttl(&self, key: &str) -> BoxFuture<Result<(Option<Value>, Option<Duration>)>> {
        let (mut conn, key) = (self.conn.clone(), self.prefix_str() + key);
        let (state, format) = (self.state.clone(), self.serializer);
        Box::pin(async move {
            let pending = state.pending();
            let got = redis::pipe()
                .cmd("GET")
                .arg(&key)
                .cmd("TTL")
                .arg(&key)
                .query_async::<(Option<Vec<u8>>, i64)>(&mut conn)
                .await;
            pending.answered();
            let (data, ttl) = got.map_err(|e| state.failed(e, &conn))?;
            // TTL is -1 without expiry and -2 for a missing key. Moleculer passes -1 on and its
            // stale refresh treats it as below `stale_time`, so it is a zero TTL here.
            let ttl = match ttl {
                -1 => Some(Duration::ZERO),
                t => u64::try_from(t).ok().map(Duration::from_secs),
            };
            Ok((data.and_then(|d| format.decode(&d).ok()), ttl))
        })
    }

    /// Polls `SET NX PX` until it wins or `ttl` has passed. Moleculer needs redlock for this.
    fn lock(&self, key: &str, ttl: Option<Duration>) -> BoxFuture<Result<Unlock>> {
        let (this, key) = (self.clone(), key.to_string());
        Box::pin(async move {
            let deadline = tokio::time::Instant::now() + ttl.unwrap_or(LOCK_TTL);
            loop {
                if let Some(unlock) = this.acquire(&key, ttl).await? {
                    return Ok(unlock);
                }
                if tokio::time::Instant::now() >= deadline {
                    return Err(Error::server("Cache lock timed out"));
                }
                tokio::time::sleep(LOCK_POLL).await;
            }
        })
    }

    fn try_lock(&self, key: &str, ttl: Option<Duration>) -> BoxFuture<Result<Unlock>> {
        let (this, key) = (self.clone(), key.to_string());
        Box::pin(
            async move { (this.acquire(&key, ttl).await?).ok_or_else(|| Error::server("Locked.")) },
        )
    }

    fn get(&self, key: &str) -> BoxFuture<Result<Option<Value>>> {
        let (mut conn, key) = (self.conn.clone(), self.prefix_str() + key);
        let metrics = self.metrics.get().cloned();
        let timer = metrics.as_ref().map(CacherMetrics::get);
        let (state, format) = (self.state.clone(), self.serializer);
        Box::pin(async move {
            let pending = state.pending();
            let got = cmd("GET")
                .arg(&key)
                .query_async::<Option<Vec<u8>>>(&mut conn)
                .await;
            pending.answered();
            let data = got.map_err(|e| state.failed(e, &conn));
            if let (Some(m), Ok(Some(_))) = (&metrics, &data) {
                m.found();
            }
            end(timer);
            // unparsable data counts as a miss
            Ok(data?.and_then(|d| format.decode(&d).ok()))
        })
    }

    fn set(&self, key: &str, value: Value, ttl: Option<Duration>) -> BoxFuture<Result<()>> {
        let (mut conn, key) = (self.conn.clone(), self.prefix_str() + key);
        let ttl = ttl.or(self.ttl).filter(|t| !t.is_zero());
        let timer = self.metrics.get().map(CacherMetrics::set);
        let (state, format) = (self.state.clone(), self.serializer);
        Box::pin(async move {
            let mut set = cmd("SET");
            set.arg(&key).arg(format.encode(&value)?);
            if let Some(ttl) = ttl {
                set.arg("PX").arg(ttl.as_millis().max(1) as u64);
            }
            let pending = state.pending();
            let res = set.query_async::<()>(&mut conn).await;
            pending.answered();
            end(timer);
            res.map_err(|e| state.failed(e, &conn))
        })
    }

    fn del(&self, keys: &[&str]) -> BoxFuture<Result<()>> {
        let prefix = self.prefix_str();
        let keys: Vec<String> = keys.iter().map(|k| format!("{prefix}{k}")).collect();
        let mut conn = self.conn.clone();
        let timer = self.metrics.get().map(CacherMetrics::del);
        let state = self.state.clone();
        Box::pin(async move {
            if keys.is_empty() {
                end(timer);
                return Ok(());
            }
            let res = cmd("DEL").arg(&keys).query_async::<()>(&mut conn).await;
            end(timer);
            res.map_err(|e| state.failed(e, &conn))
        })
    }

    fn clean(&self, patterns: &[&str]) -> BoxFuture<Result<()>> {
        let prefix = self.prefix_str();
        let patterns: Vec<String> = (patterns.iter())
            .map(|p| format!("{prefix}{}", p.replace("**", "*")))
            .collect();
        let mut conn = self.conn.clone();
        let timer = self.metrics.get().map(CacherMetrics::clean);
        Box::pin(async move {
            let mut res = Ok(());
            for pattern in patterns {
                res = res.and(conn.scan_del(&pattern).await);
            }
            end(timer);
            res
        })
    }
}

/// One server or a cluster behind the same commands.
#[derive(Clone)]
enum Conn {
    Single(ConnectionManager),
    Lazy(Arc<Lazy>),
    Cluster(ClusterConnection),
}

/// A single server that is connected by the first command.
struct Lazy {
    client: Client,
    manager: OnceLock<ConnectionManager>,
    /// The connection attempt that is running, or the last one.
    attempt: Mutex<Option<Attempt>>,
}

/// The outcome of a connection attempt, `None` while it runs.
type Attempt = watch::Receiver<Option<RedisResult<ConnectionManager>>>;

impl Lazy {
    /// Commands that arrive while connecting share one attempt and its error, instead of
    /// connecting one after the other.
    async fn manager(self: &Arc<Self>) -> RedisResult<ConnectionManager> {
        if let Some(manager) = self.manager.get() {
            return Ok(manager.clone());
        }
        let mut attempt = self.attempt();
        let done = attempt.wait_for(Option::is_some).await;
        match done.ok().and_then(|outcome| outcome.clone()) {
            Some(outcome) => outcome,
            None => Err(std::io::Error::from(std::io::ErrorKind::ConnectionAborted).into()),
        }
    }

    /// Runs in a task of its own, so a cancelled command does not cancel it.
    fn attempt(self: &Arc<Self>) -> Attempt {
        let mut slot = self.attempt.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(running) = slot.as_ref()
            && running.borrow().is_none()
            && running.has_changed().is_ok()
        {
            return running.clone();
        }
        let (done, attempt) = watch::channel(None);
        let lazy = self.clone();
        tokio::spawn(async move {
            let made = ConnectionManager::new_with_config(lazy.client.clone(), manager_config());
            let made = made.await;
            if let Ok(manager) = &made {
                let _ = lazy.manager.set(manager.clone());
            }
            let _ = done.send(Some(made));
        });
        *slot = Some(attempt.clone());
        attempt
    }
}

/// A lock in Redis with our token, released on drop.
struct Held(Option<(String, String, Conn)>);

impl Drop for Held {
    fn drop(&mut self) {
        // best effort: the lock expires by itself anyway
        if let Some((key, token, mut conn)) = self.0.take()
            && let Ok(handle) = tokio::runtime::Handle::try_current()
        {
            handle.spawn(async move {
                let _ = cmd("EVAL")
                    .arg(UNLOCK)
                    .arg(1)
                    .arg(key)
                    .arg(token)
                    .query_async::<i64>(&mut conn)
                    .await;
            });
        }
    }
}

/// A lost server fails a command after a few quick attempts, not after the library default
/// of several seconds: until then every cached call would wait.
fn manager_config() -> ConnectionManagerConfig {
    ConnectionManagerConfig::new()
        .set_number_of_retries(RECONNECT_RETRIES)
        .set_max_delay(RECONNECT_MAX_DELAY)
        .set_response_timeout(Some(RESPONSE_TIMEOUT))
}

impl ConnectionLike for Conn {
    fn req_packed_command<'a>(&'a mut self, cmd: &'a Cmd) -> RedisFuture<'a, redis::Value> {
        match self {
            Self::Single(c) => c.req_packed_command(cmd),
            Self::Lazy(l) => {
                let l = l.clone();
                Box::pin(async move {
                    let mut manager = l.manager().await?;
                    manager.req_packed_command(cmd).await
                })
            }
            Self::Cluster(c) => c.req_packed_command(cmd),
        }
    }

    fn req_packed_commands<'a>(
        &'a mut self,
        pipeline: &'a redis::Pipeline,
        offset: usize,
        count: usize,
    ) -> RedisFuture<'a, Vec<redis::Value>> {
        match self {
            Self::Single(c) => c.req_packed_commands(pipeline, offset, count),
            Self::Lazy(l) => {
                let l = l.clone();
                Box::pin(async move {
                    let mut manager = l.manager().await?;
                    manager.req_packed_commands(pipeline, offset, count).await
                })
            }
            Self::Cluster(c) => c.req_packed_commands(pipeline, offset, count),
        }
    }

    fn get_db(&self) -> i64 {
        match self {
            Self::Single(c) => c.get_db(),
            Self::Lazy(l) => l.manager.get().map_or(0, ConnectionLike::get_db),
            Self::Cluster(c) => c.get_db(),
        }
    }
}

impl Conn {
    /// A single server that is connected: the only kind that is told to quit.
    fn is_connected_single(&self) -> bool {
        match self {
            Self::Single(_) => true,
            Self::Lazy(l) => l.manager.get().is_some(),
            Self::Cluster(_) => false,
        }
    }

    /// Deletes the keys matching `pattern`. On a cluster every master node is scanned, as
    /// Moleculer's `_clusterScanDel`; replicas would refuse the deletion.
    async fn scan_del(&mut self, pattern: &str) -> Result<()> {
        let Self::Cluster(cluster) = self else {
            return self.scan_del_node(pattern, None).await;
        };
        let nodes: String = cmd("CLUSTER")
            .arg("NODES")
            .query_async(cluster)
            .await
            .map_err(fail)?;
        // A node that fails does not keep the others from being cleaned.
        let mut res = Ok(());
        for node in master_nodes(&nodes) {
            res = res.and(self.scan_del_node(pattern, Some(node)).await);
        }
        res
    }

    /// SCAN with MATCH on one node (the only one when `node` is `None`), deleting each batch.
    async fn scan_del_node(&mut self, pattern: &str, node: Option<(String, u16)>) -> Result<()> {
        let mut cursor = 0u64;
        loop {
            let mut scan = cmd("SCAN");
            scan.arg(cursor)
                .arg("MATCH")
                .arg(pattern)
                .arg("COUNT")
                .arg(SCAN_COUNT);
            let (next, keys): (u64, Vec<String>) = match (&mut *self, &node) {
                (Self::Cluster(c), Some((host, port))) => {
                    let routing = RoutingInfo::SingleNode(SingleNodeRoutingInfo::ByAddress {
                        host: host.clone(),
                        port: *port,
                    });
                    let value = c.route_command(scan, routing).await.map_err(fail)?;
                    redis::from_redis_value(value).map_err(|e| Error::server(e.to_string()))?
                }
                _ => scan.query_async(self).await.map_err(fail)?,
            };
            if !keys.is_empty() {
                cmd("DEL")
                    .arg(&keys)
                    .query_async::<()>(self)
                    .await
                    .map_err(fail)?;
            }
            if next == 0 {
                return Ok(());
            }
            cursor = next;
        }
    }
}

/// Host and port of the master nodes in a `CLUSTER NODES` reply.
fn master_nodes(reply: &str) -> Vec<(String, u16)> {
    reply
        .lines()
        .filter_map(|line| {
            let mut fields = line.split_whitespace();
            let addr = fields.nth(1)?;
            let flags = fields.next()?;
            // `fail?` is only suspected by this node, so it is still cleaned
            let has = |flag| flags.split(',').any(|f| f == flag);
            if !has("master") || has("fail") {
                return None;
            }
            // `ip:port@cport[,hostname]`; the ip is empty when the node has only a hostname
            let (endpoint, hostname) = addr
                .split_once(',')
                .map_or((addr, None), |(a, h)| (a, Some(h)));
            let (host_port, _) = endpoint.split_once('@').unwrap_or((endpoint, ""));
            let (host, port) = host_port.rsplit_once(':')?;
            let host = if host.is_empty() { hostname? } else { host };
            Some((host.to_string(), port.parse().ok()?))
        })
        .collect()
}

fn end(timer: Option<CacherTimer>) {
    if let Some(timer) = timer {
        timer.end();
    }
}

fn fail(err: impl std::fmt::Display) -> Error {
    Error::server(format!("Redis cacher: {err}"))
}
