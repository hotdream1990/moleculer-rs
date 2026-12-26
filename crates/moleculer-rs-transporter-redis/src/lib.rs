//! Redis transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `redis` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/redis.js

#[cfg(feature = "tls")]
#[macro_use]
mod tls;

mod discoverer;
mod links;
mod publisher;

pub use discoverer::RedisDiscoverer;

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter};
use tokio::task::JoinHandle;

use links::{Attached, Link};
use publisher::Publisher;

const DEFAULT_MAX_PACKET_SIZE: usize = 16 * 1024 * 1024;

/// How long the packets that `stop` waits for may take (DISCONNECT and the INFO without
/// services): a server that hangs must not hold it up for a whole command timeout.
const FAREWELL_TIMEOUT: Duration = Duration::from_secs(5);

/// Redis transporter, wire-compatible with the Moleculer JS `RedisTransporter`.
pub struct Redis {
    target: Target,
    max_packet_size: usize,
    #[cfg(feature = "tls")]
    tls: tls::TlsFiles,
    attached: Attached,
    state: Arc<Mutex<Option<State>>>,
}

impl std::fmt::Debug for Redis {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Redis")
            .field("max_packet_size", &self.max_packet_size)
            .finish_non_exhaustive()
    }
}

#[derive(Clone)]
enum Target {
    Single(String),
    Cluster(Vec<String>),
}

struct State {
    publisher: Publisher,
    reader: JoinHandle<()>,
}

impl Redis {
    /// Creates a transporter for `url`, e.g. `redis://localhost:6379`.
    /// With the `tls` feature `rediss://` URLs are accepted.
    pub fn new(url: impl Into<String>) -> Self {
        Self::with_target(Target::Single(url.into()))
    }

    /// Creates a transporter for a Redis Cluster, as Moleculer's `cluster: { nodes }`. `nodes` are
    /// URLs of cluster nodes (any subset); the rest is found through them. Messages travel as
    /// pub/sub over RESP3, so the servers must be Redis 6 or newer.
    ///
    /// Moleculer (ioredis) subscribes on one random node, this on the node that owns each topic's
    /// slot. PUBLISH reaches every node of a cluster, so both receive the same messages.
    pub fn cluster(nodes: impl IntoIterator<Item = impl Into<String>>) -> Self {
        Self::with_target(Target::Cluster(nodes.into_iter().map(Into::into).collect()))
    }

    fn with_target(target: Target) -> Self {
        Self {
            target,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            #[cfg(feature = "tls")]
            tls: tls::TlsFiles::default(),
            attached: Arc::new(OnceLock::new()),
            state: Arc::default(),
        }
    }

    /// Largest incoming message to accept, in bytes (default 16 MiB, `0` means no limit). The
    /// client library has no such limit, so a larger message is read in full, then dropped
    /// (logged at warn).
    #[must_use]
    pub fn max_packet_size(mut self, bytes: usize) -> Self {
        self.max_packet_size = bytes;
        self
    }

    #[cfg(feature = "tls")]
    tls_setters!();

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Transporter for Redis {
    fn attach(&self, cluster: Cluster) {
        let _ = self.attached.set(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let attached = self.attached.clone();
        let target = self.target.clone();
        let max = self.max_packet_size;
        #[cfg(feature = "tls")]
        let tls = self.tls.clone();
        Box::pin(async move {
            let Link { publisher, reader } = match target {
                Target::Single(url) => {
                    let client = open_client(
                        &url,
                        #[cfg(feature = "tls")]
                        &tls,
                    )?;
                    links::connect_single(client, subscriptions, incoming, attached, max).await?
                }
                Target::Cluster(nodes) => {
                    let builder = move || {
                        links::cluster_builder(
                            &nodes,
                            #[cfg(feature = "tls")]
                            &tls,
                        )
                    };
                    links::connect_cluster(builder, subscriptions, incoming, attached, max).await?
                }
            };
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(State { publisher, reader });
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let publisher = self.state().as_ref().map(|s| s.publisher.clone());
        let farewell = topic.ends_with(".DISCONNECT") || topic.ends_with(".INFO");
        let sent = async move {
            let publisher =
                publisher.ok_or_else(|| Error::server("Redis transporter is not connected"))?;
            publisher.publish(topic, data).await.map_err(redis_error)
        };
        if !farewell {
            return Box::pin(sent);
        }
        Box::pin(async move {
            let sent = tokio::time::timeout(FAREWELL_TIMEOUT, sent).await;
            sent.unwrap_or_else(|_| Err(redis_error("publishing timed out")))
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let state = self.state().take();
        Box::pin(async move {
            if let Some(state) = state {
                state.reader.abort();
            }
            Ok(())
        })
    }
}

/// A Redis client for `url`, with the CA and client certificate of `tls` when given.
pub(crate) fn open_client(
    url: &str,
    #[cfg(feature = "tls")] tls: &tls::TlsFiles,
) -> Result<redis::Client> {
    #[cfg(feature = "tls")]
    if let Some(certs) = tls.certs()? {
        if !tls::is_tls_url(url) {
            return Err(tls::plaintext_error());
        }
        return redis::Client::build_with_tls(url, certs).map_err(redis_error);
    }
    redis::Client::open(url).map_err(redis_error)
}

pub(crate) fn redis_error(err: impl fmt::Display) -> Error {
    Error::server(format!("Redis: {err}"))
}
