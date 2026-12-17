//! Redis transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `redis` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/redis.js

mod discoverer;
mod links;

pub use discoverer::RedisDiscoverer;

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, OnceLock},
};

use moleculer_rs_core::{BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter};
use tokio::task::JoinHandle;

use links::{Attached, Link, Publisher};

/// Redis transporter, wire-compatible with the Moleculer JS `RedisTransporter`.
pub struct Redis {
    target: Target,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
    attached: Attached,
    state: Arc<Mutex<Option<State>>>,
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
            #[cfg(feature = "tls")]
            ca_file: None,
            attached: Arc::new(OnceLock::new()),
            state: Arc::default(),
        }
    }

    /// Trusts the PEM certificates in `path` instead of the native roots (`rediss://` only).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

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
        #[cfg(feature = "tls")]
        let ca_file = self.ca_file.clone();
        Box::pin(async move {
            let Link { publisher, reader } = match target {
                Target::Single(url) => {
                    let client = open_client(
                        &url,
                        #[cfg(feature = "tls")]
                        ca_file.as_deref(),
                    )?;
                    links::connect_single(client, subscriptions, incoming, attached).await?
                }
                Target::Cluster(nodes) => {
                    let builder = || {
                        links::cluster_builder(
                            &nodes,
                            #[cfg(feature = "tls")]
                            ca_file.as_deref(),
                        )
                    };
                    links::connect_cluster(builder, subscriptions, incoming, attached).await?
                }
            };
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(State { publisher, reader });
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let publisher = self.state().as_ref().map(|s| s.publisher.clone());
        Box::pin(async move {
            let mut publisher =
                publisher.ok_or_else(|| Error::server("Redis transporter is not connected"))?;
            publisher.publish(topic, data).await.map_err(redis_error)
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

/// A Redis client for `url`, trusting the PEM certificates in `ca_file` when given.
pub(crate) fn open_client(
    url: &str,
    #[cfg(feature = "tls")] ca_file: Option<&std::path::Path>,
) -> Result<redis::Client> {
    #[cfg(feature = "tls")]
    if let Some(path) = ca_file {
        let root_cert = std::fs::read(path)
            .map_err(|e| Error::server(format!("Redis: read {}: {e}", path.display())))?;
        let certs = redis::TlsCertificates {
            client_tls: None,
            root_cert: Some(root_cert),
        };
        return redis::Client::build_with_tls(url, certs).map_err(redis_error);
    }
    redis::Client::open(url).map_err(redis_error)
}

pub(crate) fn redis_error(err: impl fmt::Display) -> Error {
    Error::server(format!("Redis: {err}"))
}
