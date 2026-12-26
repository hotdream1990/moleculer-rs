//! etcd3 discoverer for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): nodes find
//! each other through keys in etcd, as Moleculer's `registry.discoverer: "etcd3://..."`.

// Ported from moleculerjs/moleculer src/registry/discoverers/etcd3.js

use std::{
    collections::HashSet,
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};

use etcd_client::{
    Client, ConnectOptions, GetOptions, LeaseKeepAliveStream, LeaseKeeper, PutOptions,
};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter,
};
use serde_json::{Value, json};
use tokio::{sync::Notify, task::JoinHandle};

/// Lease of the INFO key, kept alive every round (JS: 60 s).
const INFO_LEASE_SECS: i64 = 60;

/// How long a round waits for etcd to answer a keep-alive.
const KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(5);

/// Bound of every etcd request and connect, and of the cleanup on disconnect.
const REQUEST_TIMEOUT: Duration = Duration::from_secs(5);

/// Wraps a transporter so nodes find each other through keys in etcd instead of DISCOVER,
/// INFO and HEARTBEAT packets. Requests and events still go through the wrapped transporter.
/// Every node of the cluster must use it, with the same etcd.
pub struct EtcdDiscoverer<T> {
    inner: T,
    endpoints: Vec<String>,
    credentials: Option<(String, String)>,
    full_check: u32,
    cluster: Arc<OnceLock<Cluster>>,
    wake: Arc<Notify>,
    task: Arc<Mutex<Option<Running>>>,
}

impl<T: std::fmt::Debug> std::fmt::Debug for EtcdDiscoverer<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EtcdDiscoverer")
            .field("inner", &self.inner)
            .field("full_check", &self.full_check)
            .finish_non_exhaustive()
    }
}

/// The discovery task, its etcd client and its stop signal, for `disconnect`.
type Running = (JoinHandle<()>, Client, Arc<Notify>);

impl<T> EtcdDiscoverer<T> {
    /// Discovers through etcd at `endpoints`: `etcd3://host:2379` (as in Moleculer) or
    /// `http://host:2379`, several separated by commas.
    pub fn new(inner: T, endpoints: impl Into<String>) -> Self {
        let endpoints = endpoints.into();
        let endpoints = endpoints
            .split(',')
            .map(|e| e.trim().replace("etcd3://", ""))
            .collect();
        Self {
            inner,
            endpoints,
            credentials: None,
            full_check: 10,
            cluster: Arc::default(),
            wake: Arc::default(),
            task: Arc::default(),
        }
    }

    /// Authenticates with an etcd user name and password. Without it the connection is
    /// anonymous, and there is no TLS (the `etcd-client` TLS feature is not compiled in), so
    /// the password and every key travel in clear text: use it on a private network only.
    #[must_use]
    pub fn auth(mut self, user: impl Into<String>, pass: impl Into<String>) -> Self {
        self.credentials = Some((user.into(), pass.into()));
        self
    }

    /// Reads every heartbeat body (CPU usage) once in this many rounds; `0` never (JS `fullCheck`).
    pub fn full_check(mut self, rounds: u32) -> Self {
        self.full_check = rounds;
        self
    }
}

impl<T: Transporter> Transporter for EtcdDiscoverer<T> {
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
        let (endpoints, cluster) = (self.endpoints.clone(), self.cluster.get().cloned());
        let credentials = self.credentials.clone();
        let (wake, full_check, slot) = (self.wake.clone(), self.full_check, self.task.clone());
        Box::pin(async move {
            let cluster =
                cluster.ok_or_else(|| etcd_error("discoverer not attached to a broker"))?;
            let (every, timeout) = cluster.heartbeat_times();
            if every.is_zero() {
                return Err(etcd_error("the heartbeat interval must be above zero"));
            }
            let mut options = ConnectOptions::new()
                .with_timeout(REQUEST_TIMEOUT)
                .with_connect_timeout(REQUEST_TIMEOUT);
            if let Some((user, pass)) = credentials {
                // A token is lost when etcd restarts, and a JWT expires.
                options = options.with_user(user, pass).with_auto_token_refresh(true);
            }
            // Before the transporter: a failed attempt is tried again, and the wrapped
            // transporter must not be connected twice.
            let client = Client::connect(endpoints, Some(options))
                .await
                .map_err(etcd_error)?;
            inner.await?;
            let round = Round::new(client.clone(), cluster, full_check, timeout);
            let stop = Arc::new(Notify::new());
            let task = tokio::spawn(round.run(wake, stop.clone(), every));
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some((task, client, stop));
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
        let (inner, cluster) = (self.inner.disconnect(), self.cluster.get().cloned());
        Box::pin(async move {
            if let (Some((mut task, mut client, stop)), Some(cluster)) = (running, cluster) {
                // The running round ends first, so no write of it lands after the delete.
                stop.notify_one();
                if tokio::time::timeout(REQUEST_TIMEOUT, &mut task)
                    .await
                    .is_err()
                {
                    task.abort();
                    let _ = task.await;
                }
                // As JS `localNodeDisconnected`: drop this node's INFO and heartbeat keys.
                let keys = Keys::new(&cluster);
                let cleanup = async {
                    let _ = client.delete(keys.info.as_str(), None).await;
                    let prefix = Some(etcd_client::DeleteOptions::new().with_prefix());
                    let _ = client.delete(format!("{}/", keys.beat), prefix).await;
                };
                if tokio::time::timeout(REQUEST_TIMEOUT, cleanup)
                    .await
                    .is_err()
                {
                    tracing::warn!("etcd did not answer, the keys of this node stay until expiry");
                }
            }
            inner.await
        })
    }
}

/// etcd key names of this node.
struct Keys {
    prefix: String,
    beat: String,
    info: String,
    node_id: String,
}

impl Keys {
    fn new(cluster: &Cluster) -> Self {
        let prefix = match cluster.namespace().as_str() {
            "" => "moleculer/discovery".to_owned(),
            ns => format!("moleculer-{ns}/discovery"),
        };
        let node_id = cluster.node_id();
        let instance = cluster.local_info()["instanceID"]
            .as_str()
            .unwrap_or_default()
            .to_owned();
        let hash: String = instance.chars().take(8).collect();
        Self {
            beat: format!("{prefix}/beats/{node_id}/{hash}"),
            info: format!("{prefix}/info/{node_id}"),
            prefix,
            node_id,
        }
    }
}

/// A key held by a lease that is kept alive every round, and the sequence it was written for.
struct Leased {
    id: i64,
    keeper: LeaseKeeper,
    answers: LeaseKeepAliveStream,
    seq: u64,
}

impl Leased {
    /// Whether etcd still has the lease: it does not after the node was stopped for longer
    /// than the lease, and then the key is gone.
    async fn keep_alive(&mut self) -> bool {
        let answer = async {
            self.keeper.keep_alive().await.ok()?;
            self.answers.message().await.ok().flatten()
        };
        match tokio::time::timeout(KEEP_ALIVE_TIMEOUT, answer).await {
            Ok(Some(answer)) => answer.ttl() > 0,
            _ => false,
        }
    }
}

/// One heartbeat round, as JS `sendLocalNodeInfo`, `sendHeartbeat` and `collectOnlineNodes`.
struct Round {
    client: Client,
    cluster: Cluster,
    keys: Keys,
    full_check: u32,
    beat_ttl: i64,
    rounds: u32,
    info: Option<Leased>,
    beat: Option<Leased>,
}

impl Round {
    fn new(client: Client, cluster: Cluster, full_check: u32, timeout: Duration) -> Self {
        let keys = Keys::new(&cluster);
        let beat_ttl = timeout.as_secs().max(1) as i64;
        Self {
            client,
            cluster,
            keys,
            full_check,
            beat_ttl,
            rounds: 0,
            info: None,
            beat: None,
        }
    }

    async fn run(mut self, wake: Arc<Notify>, stop: Arc<Notify>, every: Duration) {
        let mut tick = tokio::time::interval(every);
        loop {
            tokio::select! {
                biased;
                _ = stop.notified() => return,
                _ = tick.tick() => {}
                _ = wake.notified() => {}
            }
            if let Err(err) = self.once().await {
                tracing::warn!(%err, "etcd discoverer round failed");
            }
        }
    }

    async fn once(&mut self) -> Result<()> {
        let mut info = self.cluster.local_info();
        let seq = info["seq"].as_u64().unwrap_or(0);
        info["ver"] = "5".into();
        info["sender"] = self.keys.node_id.as_str().into();
        let key = self.keys.info.clone();
        let current = self.info.take();
        self.info = self
            .write(current, key, info.to_string(), seq, INFO_LEASE_SECS, false)
            .await?;
        let cpu = self
            .cluster
            .nodes()
            .iter()
            .find(|n| n.local)
            .map_or(0.0, |n| n.cpu);
        let body = json!({ "sender": self.keys.node_id, "ver": "5", "cpu": cpu, "seq": seq, "instanceID": info["instanceID"] });
        let key = format!("{}/{seq}", self.keys.beat);
        let current = self.beat.take();
        self.beat = self
            .write(current, key, body.to_string(), seq, self.beat_ttl, true)
            .await?;
        self.collect().await
    }

    /// Keeps a leased key alive, or writes it under a new lease when `seq` changed: revoking
    /// the old lease drops the old key, as in JS. With `rewrite` the value is put again every
    /// time, as JS does for the heartbeat, whose CPU usage changes.
    async fn write(
        &mut self,
        current: Option<Leased>,
        key: String,
        value: String,
        seq: u64,
        ttl: i64,
        rewrite: bool,
    ) -> Result<Option<Leased>> {
        if let Some(mut leased) = current {
            if leased.seq == seq && leased.keep_alive().await {
                let options = Some(PutOptions::new().with_lease(leased.id));
                if rewrite && let Err(err) = self.client.put(key, value, options).await {
                    tracing::warn!(%err, "etcd heartbeat not updated");
                }
                return Ok(Some(leased));
            }
            let _ = self.client.lease_revoke(leased.id).await;
        }
        let id = self
            .client
            .lease_grant(ttl, None)
            .await
            .map_err(etcd_error)?
            .id();
        let options = Some(PutOptions::new().with_lease(id));
        self.client
            .put(key, value, options)
            .await
            .map_err(etcd_error)?;
        let (keeper, answers) = self.client.lease_keep_alive(id).await.map_err(etcd_error)?;
        Ok(Some(Leased {
            id,
            keeper,
            answers,
            seq,
        }))
    }

    async fn collect(&mut self) -> Result<()> {
        let beats = format!("{}/beats/", self.keys.prefix);
        self.rounds += 1;
        let full = self.full_check > 0 && self.rounds.is_multiple_of(self.full_check);
        let options = GetOptions::new().with_prefix();
        let options = if full {
            options
        } else {
            options.with_keys_only()
        };
        let found = self
            .client
            .get(beats.as_str(), Some(options))
            .await
            .map_err(etcd_error)?;
        let mut gone: HashSet<String> = self
            .cluster
            .nodes()
            .into_iter()
            .filter(|n| n.available && !n.local)
            .map(|n| n.id.to_string())
            .collect();
        for kv in found.kvs() {
            let key = kv.key_str().unwrap_or_default();
            let mut parts = key.strip_prefix(&beats).unwrap_or_default().split('/');
            let (Some(node), Some(hash), Some(seq)) = (parts.next(), parts.next(), parts.next())
            else {
                continue;
            };
            if node == self.keys.node_id {
                continue;
            }
            gone.remove(node);
            let cpu = serde_json::from_slice::<Value>(kv.value())
                .ok()
                .and_then(|b| b["cpu"].as_f64());
            if self.cluster.beat(node, hash, seq.parse().unwrap_or(0), cpu) {
                self.discover(node).await;
            }
        }
        for node in gone {
            tracing::info!(node, "node has no heartbeat in etcd any more");
            self.cluster.disconnected_unexpectedly(&node);
        }
        Ok(())
    }

    /// Reads the INFO of a node, as JS `discoverNode`.
    async fn discover(&mut self, node: &str) {
        let key = format!("{}/info/{node}", self.keys.prefix);
        let found = self.client.get(key, None).await.ok();
        let info = found
            .as_ref()
            .and_then(|r| r.kvs().first())
            .and_then(|kv| serde_json::from_slice::<Value>(kv.value()).ok());
        match info {
            Some(info) => self.cluster.process_info(node, info),
            None => tracing::warn!(node, "no INFO for node in etcd"),
        }
    }
}

fn etcd_error(err: impl std::fmt::Display) -> Error {
    Error::server(format!("etcd: {err}"))
}
