//! Kafka transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! It is a crate of its own: add `moleculer-rs-transporter-kafka` next to `moleculer-rs`.

// Ported from moleculerjs/moleculer src/transporters/kafka.js

mod session;
#[cfg(feature = "tls")]
mod tls;
mod topics;

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use chrono::Utc;
use moleculer_rs_core::{BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter};
use rskafka::{client::partition::Compression, record::Record};
use session::{Connector, Cursor, Session, Watch, unreachable, watch};
use tokio::{sync::Notify, task::JoinHandle};

/// Moleculer publishes everything to partition 0.
const PARTITION: i32 = 0;
/// A produce that takes longer says the brokers are gone.
const PUBLISH_TIMEOUT: Duration = Duration::from_secs(10);
/// Gives up a first connect that hangs; the node tries again.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(30);

const DEFAULT_MAX_PACKET_SIZE: usize = 16 * 1024 * 1024;

/// Kafka transporter, wire-compatible with the Moleculer JS `KafkaTransporter`.
///
/// Every topic has one partition. Each node reads all its topics from the latest offset,
/// like a consumer group of its own. As in Moleculer JS, a message is not read again: what a node
/// had when it died, or was sent while it was away, is lost.
pub struct Kafka {
    brokers: Vec<String>,
    replication_factor: i16,
    max_packet_size: usize,
    #[cfg(feature = "tls")]
    tls: Option<tls::Files>,
    /// An `ssl://` or `kafkas://` broker, which only the `tls` feature can honour.
    #[cfg(not(feature = "tls"))]
    tls_requested: bool,
    session: Arc<Mutex<Option<Arc<Session>>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
    supervisor: Arc<Mutex<Option<JoinHandle<()>>>>,
    failed: Arc<Notify>,
}

impl std::fmt::Debug for Kafka {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Kafka")
            .field("max_packet_size", &self.max_packet_size)
            .finish_non_exhaustive()
    }
}

impl Kafka {
    /// Creates a transporter for bootstrap `brokers`: `host:port`, comma separated,
    /// with an optional `kafka://` prefix.
    /// With the `tls` feature, `ssl://` or `kafkas://` turns TLS on.
    pub fn new(brokers: impl AsRef<str>) -> Self {
        let brokers_src = brokers.as_ref();
        let tls_requested = ["ssl://", "kafkas://"]
            .iter()
            .any(|p| brokers_src.contains(p));
        let brokers = brokers_src
            .split(',')
            .map(|b| b.trim().trim_start_matches("kafka://"))
            .map(|b| {
                b.trim_start_matches("ssl://")
                    .trim_start_matches("kafkas://")
            })
            .filter(|b| !b.is_empty())
            .map(str::to_owned)
            .collect();
        Self {
            brokers,
            replication_factor: 1,
            max_packet_size: DEFAULT_MAX_PACKET_SIZE,
            #[cfg(feature = "tls")]
            tls: tls_requested.then(Default::default),
            #[cfg(not(feature = "tls"))]
            tls_requested,
            session: Arc::default(),
            cluster: Arc::default(),
            supervisor: Arc::default(),
            failed: Arc::default(),
        }
    }

    /// Replication factor of topics this node creates. Default 1.
    #[must_use]
    pub fn replication_factor(mut self, factor: i16) -> Self {
        self.replication_factor = factor;
        self
    }

    /// Largest incoming record to accept, in bytes (default 16 MiB, `0` means no limit). The
    /// fetches are capped at this size, and a larger record is skipped (logged at warn).
    #[must_use]
    pub fn max_packet_size(mut self, bytes: usize) -> Self {
        self.max_packet_size = bytes;
        self
    }

    /// Connects over TLS with the native roots (also set by an `ssl://` or `kafkas://` prefix).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls(mut self) -> Self {
        self.tls.get_or_insert_default();
        self
    }

    /// Connects over TLS trusting the PEM certificates in `path` instead of the native roots
    /// (JS `tls.ca`).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.get_or_insert_default().ca = Some(path.into());
        self
    }

    /// Connects over TLS with a PEM client certificate (JS `tls.cert`); needs
    /// [`tls_client_key`](Self::tls_client_key).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_cert(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.get_or_insert_default().cert = Some(path.into());
        self
    }

    /// PEM private key of the client certificate (JS `tls.key`).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_client_key(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.tls.get_or_insert_default().key = Some(path.into());
        self
    }

    /// How to reach the brokers.
    fn connector(&self) -> Result<Connector> {
        // Without the feature an `ssl://` broker would be reached in plaintext.
        #[cfg(not(feature = "tls"))]
        if self.tls_requested {
            return Err(kafka_error(
                "ssl:// and kafkas:// brokers need the `tls` feature of moleculer-rs-transporter-kafka",
            ));
        }
        Ok(Connector {
            brokers: self.brokers.clone(),
            replication_factor: self.replication_factor,
            max_packet_size: self.max_packet_size,
            #[cfg(feature = "tls")]
            tls: self.tls.as_ref().map(tls::client_config).transpose()?,
        })
    }
}

impl Transporter for Kafka {
    fn attach(&self, cluster: Cluster) {
        *lock(&self.cluster) = Some(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let connector = self.connector();
        let cluster = lock(&self.cluster).clone();
        let (slot, failed) = (self.session.clone(), self.failed.clone());
        let supervisor = self.supervisor.clone();
        let subscriptions: Vec<(Subscription, Cursor)> = subscriptions
            .into_iter()
            .map(|s| (s, Cursor::new((-1).into())))
            .collect();
        Box::pin(async move {
            let connector = connector?;
            let opened = tokio::time::timeout(
                CONNECT_TIMEOUT,
                Session::open(&connector, &subscriptions, &incoming),
            )
            .await
            .unwrap_or_else(|_| Err(Error::server("Kafka: connecting timed out")));
            let opened = opened.inspect_err(|err| {
                if let Some(cluster) = &cluster {
                    cluster.transporter_error_of("publisherError", err);
                }
            })?;
            *lock(&slot) = Some(Arc::new(opened));
            let task = tokio::spawn(watch(Watch {
                connector,
                subscriptions,
                incoming,
                slot,
                cluster,
                failed,
            }));
            *lock(&supervisor) = Some(task);
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let session = lock(&self.session).clone();
        let failed = self.failed.clone();
        Box::pin(async move {
            let session =
                session.ok_or_else(|| Error::server("Kafka transporter is not connected"))?;
            let record = Record {
                key: None,
                value: Some(data),
                headers: Default::default(),
                timestamp: Utc::now(),
            };
            let sent = async {
                let part = session.producer(&topic).await?;
                part.produce(vec![record], Compression::NoCompression).await
            };
            match tokio::time::timeout(PUBLISH_TIMEOUT, sent).await {
                Ok(Ok(_)) => Ok(()),
                Ok(Err(err)) => {
                    if unreachable(&err) {
                        failed.notify_one();
                    }
                    Err(kafka_error(err))
                }
                Err(_) => {
                    failed.notify_one();
                    Err(Error::server("Kafka: publish timed out"))
                }
            }
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        if let Some(task) = lock(&self.supervisor).take() {
            task.abort();
        }
        // The readers stop as the session is dropped.
        drop(lock(&self.session).take());
        Box::pin(async { Ok(()) })
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn kafka_error(err: impl fmt::Display) -> Error {
    Error::server(format!("Kafka: {err}"))
}
