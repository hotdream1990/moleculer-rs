//! Redis transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `redis` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/redis.js

mod discoverer;

pub use discoverer::RedisDiscoverer;

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};

use futures_util::StreamExt;
use moleculer_rs_core::{BoxFuture, Error, Incoming, Result, Subscription, Transporter};
use redis::aio::MultiplexedConnection;
use tokio::task::JoinHandle;

/// Redis transporter, wire-compatible with the Moleculer JS `RedisTransporter`.
pub struct Redis {
    url: String,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
    state: Arc<Mutex<Option<State>>>,
}

struct State {
    publisher: MultiplexedConnection,
    reader: JoinHandle<()>,
}

impl Redis {
    /// Creates a transporter for `url`, e.g. `redis://localhost:6379`.
    /// With the `tls` feature `rediss://` URLs are accepted.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            #[cfg(feature = "tls")]
            ca_file: None,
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

    fn client(&self) -> Result<redis::Client> {
        open_client(
            &self.url,
            #[cfg(feature = "tls")]
            self.ca_file.as_deref(),
        )
    }

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Transporter for Redis {
    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let client = self.client();
        Box::pin(async move {
            let client = client?;
            let publisher = client
                .get_multiplexed_async_connection()
                .await
                .map_err(redis_error)?;
            let mut pubsub = client.get_async_pubsub().await.map_err(redis_error)?;
            let mut kinds = HashMap::with_capacity(subscriptions.len());
            // SUBSCRIBE is confirmed by the server, so all topics are live before the first DISCOVER.
            for Subscription { topic, kind } in subscriptions {
                pubsub.subscribe(&topic).await.map_err(redis_error)?;
                kinds.insert(topic, kind);
            }
            let mut messages = pubsub.into_on_message();
            let reader = tokio::spawn(async move {
                while let Some(msg) = messages.next().await {
                    if let Some(kind) = kinds.get(msg.get_channel_name()) {
                        incoming(*kind, msg.get_payload_bytes());
                    }
                }
            });
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(State { publisher, reader });
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let publisher = self.state().as_ref().map(|s| s.publisher.clone());
        Box::pin(async move {
            let mut publisher =
                publisher.ok_or_else(|| Error::server("Redis transporter is not connected"))?;
            redis::cmd("PUBLISH")
                .arg(topic)
                .arg(data)
                .query_async::<()>(&mut publisher)
                .await
                .map_err(redis_error)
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
