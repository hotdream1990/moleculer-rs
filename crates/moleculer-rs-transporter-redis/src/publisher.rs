//! The connections that send commands (publisher, discoverer). `redis-rs` does not reconnect when a command times out, so a
//! half-open connection is replaced here once it stops answering.

use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use redis::{
    RedisResult, Value,
    aio::{ConnectionManager, ConnectionManagerConfig},
    cluster::ClusterClient,
    cluster_async::ClusterConnection,
    cluster_routing::{MultipleNodeRoutingInfo, ResponsePolicy, RoutingInfo},
};
use tokio::time::{sleep, timeout};

/// Connections are pinged this often: a half-open one delivers nothing and never closes by
/// itself.
pub(crate) const PING_EVERY: Duration = Duration::from_secs(10);

/// How long a connection may leave a command unanswered before it counts as dead.
pub(crate) const ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

/// Time to open a connection, TLS and AUTH included.
pub(crate) const CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// A command connection to one server. The defaults of the client library (500 ms per command,
/// 1 s to connect) fail a large packet or a short stall of the server, though the server still
/// takes the command.
pub(crate) async fn manager(client: redis::Client) -> RedisResult<ConnectionManager> {
    let config = ConnectionManagerConfig::new()
        .set_response_timeout(Some(ANSWER_TIMEOUT))
        .set_connection_timeout(Some(CONNECT_TIMEOUT));
    ConnectionManager::new_with_config(client, config).await
}

/// A connection for commands, to one server or to a Redis Cluster.
#[derive(Clone)]
pub(crate) enum Conn {
    Single(ConnectionManager),
    Cluster(ClusterConnection),
}

impl Conn {
    /// PING on one node.
    pub async fn ping(&mut self) -> RedisResult<()> {
        let cmd = redis::cmd("PING");
        match self {
            Self::Single(c) => cmd.query_async::<()>(c).await,
            Self::Cluster(c) => cmd.query_async::<()>(c).await,
        }
    }

    /// Whether every node answers PING in time. An error reply is an answer too.
    async fn answers(&mut self) -> bool {
        let ping = async {
            match self {
                Self::Single(c) => redis::cmd("PING").query_async::<Value>(c).await,
                Self::Cluster(c) => {
                    let all = RoutingInfo::MultiNode((
                        MultipleNodeRoutingInfo::AllNodes,
                        Some(ResponsePolicy::AllSucceeded),
                    ));
                    c.route_command(redis::cmd("PING"), all).await
                }
            }
        };
        timeout(ANSWER_TIMEOUT, ping)
            .await
            .is_ok_and(|reply| !reply.is_err_and(|err| err.is_timeout()))
    }
}

/// Returns once `conn` has not answered PING for `ANSWER_TIMEOUT`.
pub(crate) async fn unanswering(mut conn: Conn) {
    let mut answered = Instant::now();
    loop {
        sleep(PING_EVERY).await;
        if conn.answers().await {
            answered = Instant::now();
        } else if answered.elapsed() >= ANSWER_TIMEOUT {
            return;
        }
    }
}

/// What a new publishing connection is opened from.
pub(crate) enum Source {
    Single(Box<redis::Client>),
    Cluster(Box<ClusterClient>),
}

impl Source {
    pub async fn open(&self) -> RedisResult<Conn> {
        match self {
            Self::Single(client) => manager(redis::Client::clone(client))
                .await
                .map(Conn::Single),
            Self::Cluster(client) => client.get_async_connection().await.map(Conn::Cluster),
        }
    }
}

/// The current connection for publishing or discovery, shared with the task that replaces it.
#[derive(Clone)]
pub(crate) struct Publisher(Arc<Mutex<Conn>>);

impl Publisher {
    pub fn new(conn: Conn) -> Self {
        Self(Arc::new(Mutex::new(conn)))
    }

    fn slot(&self) -> MutexGuard<'_, Conn> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn conn(&self) -> Conn {
        self.slot().clone()
    }

    /// The connection to one server; `None` for a cluster.
    pub fn single(&self) -> Option<ConnectionManager> {
        match self.conn() {
            Conn::Single(c) => Some(c),
            Conn::Cluster(_) => None,
        }
    }

    pub async fn publish(&self, topic: String, data: Vec<u8>) -> RedisResult<()> {
        let mut cmd = redis::cmd("PUBLISH");
        cmd.arg(topic).arg(data);
        match self.conn() {
            Conn::Single(mut c) => cmd.query_async(&mut c).await,
            Conn::Cluster(mut c) => cmd.query_async(&mut c).await,
        }
    }

    /// Replaces the connection whenever it stops answering, telling `dead`. Never returns.
    pub async fn keep_alive(self, source: Source, dead: impl Fn() + Send) {
        loop {
            unanswering(self.conn()).await;
            tracing::warn!("Redis does not answer, replacing the connection");
            dead();
            match source.open().await {
                Ok(conn) => *self.slot() = conn,
                Err(err) => tracing::warn!(%err, "unable to replace the Redis connection"),
            }
        }
    }
}
