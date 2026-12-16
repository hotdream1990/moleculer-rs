//! Kafka transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `kafka` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/kafka.js

mod topics;

use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use chrono::Utc;
use futures_util::StreamExt;
use moleculer_rs_core::{BoxFuture, Error, Incoming, Result, Subscription, Transporter};
use rskafka::{
    client::{
        Client, ClientBuilder,
        consumer::{StartOffset, StreamConsumerBuilder},
        partition::{Compression, OffsetAt, PartitionClient, UnknownTopicHandling},
    },
    record::Record,
};
use tokio::task::JoinHandle;
use topics::create_topics;

/// Moleculer publishes everything to partition 0.
const PARTITION: i32 = 0;
const FETCH_MAX_WAIT_MS: i32 = 500;

/// Kafka transporter, wire-compatible with the Moleculer JS `KafkaTransporter`.
///
/// Every topic has one partition. Each node reads all its topics from the latest offset,
/// like a consumer group of its own.
pub struct Kafka {
    brokers: Vec<String>,
    replication_factor: i16,
    state: Arc<Mutex<Option<State>>>,
}

struct State {
    client: Arc<Client>,
    producers: Arc<Mutex<HashMap<String, Arc<PartitionClient>>>>,
    readers: Vec<JoinHandle<()>>,
}

impl Kafka {
    /// Creates a transporter for bootstrap `brokers`: `host:port`, comma separated,
    /// with an optional `kafka://` prefix.
    pub fn new(brokers: impl AsRef<str>) -> Self {
        let brokers = brokers
            .as_ref()
            .split(',')
            .map(|b| b.trim().trim_start_matches("kafka://").to_owned())
            .filter(|b| !b.is_empty())
            .collect();
        Self {
            brokers,
            replication_factor: 1,
            state: Arc::default(),
        }
    }

    /// Replication factor of topics this node creates. Default 1.
    #[must_use]
    pub fn replication_factor(mut self, factor: i16) -> Self {
        self.replication_factor = factor;
        self
    }

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Transporter for Kafka {
    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let (brokers, factor) = (self.brokers.clone(), self.replication_factor);
        let slot = self.state.clone();
        Box::pin(async move {
            let client = Arc::new(
                ClientBuilder::new(brokers)
                    .build()
                    .await
                    .map_err(kafka_error)?,
            );
            create_topics(&client, &subscriptions, factor).await?;
            let mut readers = Vec::with_capacity(subscriptions.len());
            // Start offsets are read now, so nothing sent after connect is missed.
            for Subscription { topic, kind } in subscriptions {
                let part = client
                    .partition_client(&topic, PARTITION, UnknownTopicHandling::Retry)
                    .await
                    .map_err(kafka_error)?;
                let latest = part
                    .get_offset(OffsetAt::Latest)
                    .await
                    .map_err(kafka_error)?;
                let mut stream =
                    StreamConsumerBuilder::new(Arc::new(part), StartOffset::At(latest))
                        .with_max_wait_ms(FETCH_MAX_WAIT_MS)
                        .build();
                let incoming = incoming.clone();
                readers.push(tokio::spawn(async move {
                    loop {
                        match stream.next().await {
                            Some(Ok((record, _))) => {
                                if let Some(value) = record.record.value {
                                    incoming(kind, &value);
                                }
                            }
                            Some(Err(err)) => {
                                tracing::warn!(%err, topic, "Kafka consumer error");
                                tokio::time::sleep(Duration::from_secs(1)).await;
                            }
                            None => return,
                        }
                    }
                }));
            }
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(State {
                client,
                producers: Arc::default(),
                readers,
            });
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let state = self
            .state()
            .as_ref()
            .map(|s| (s.client.clone(), s.producers.clone()));
        Box::pin(async move {
            let (client, producers) =
                state.ok_or_else(|| Error::server("Kafka transporter is not connected"))?;
            let cached = lock(&producers).get(&topic).cloned();
            let part = match cached {
                Some(part) => part,
                None => {
                    let part = client
                        .partition_client(&topic, PARTITION, UnknownTopicHandling::Error)
                        .await
                        .map_err(kafka_error)?;
                    let part = Arc::new(part);
                    lock(&producers).insert(topic, part.clone());
                    part
                }
            };
            let record = Record {
                key: None,
                value: Some(data),
                headers: Default::default(),
                timestamp: Utc::now(),
            };
            part.produce(vec![record], Compression::NoCompression)
                .await
                .map_err(kafka_error)?;
            Ok(())
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let state = self.state().take();
        Box::pin(async move {
            for reader in state.iter().flat_map(|s| &s.readers) {
                reader.abort();
            }
            Ok(())
        })
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

fn kafka_error(err: impl fmt::Display) -> Error {
    Error::server(format!("Kafka: {err}"))
}
