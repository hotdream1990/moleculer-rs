//! One connection to the brokers: its readers and producers, and the supervisor that rebuilds
//! all of it when the brokers stop answering.
//!
//! rskafka retries for ever and, after a broker that was away for a while is back, can leave
//! fetches and produces waiting. So a failed probe throws the whole client away and builds a new
//! one; the readers go on from the offset after the last record they delivered.

use std::{
    collections::HashMap,
    sync::{
        Arc, Mutex,
        atomic::{AtomicI64, Ordering},
    },
    time::Duration,
};

use futures_util::StreamExt;
use moleculer_rs_core::{Cluster, Incoming, PacketType, Result, Subscription};
use rskafka::{
    BackoffConfig,
    client::{
        Client, ClientBuilder,
        consumer::{StartOffset, StreamConsumerBuilder},
        error::Error as KafkaError,
        partition::{OffsetAt, PartitionClient, UnknownTopicHandling},
    },
};
use tokio::{sync::Notify, task::JoinHandle};

use crate::{PARTITION, kafka_error, lock, topics::create_topics};

const FETCH_MAX_WAIT_MS: i32 = 500;
const RETRY_DELAY: Duration = Duration::from_secs(1);
const PROBE_INTERVAL: Duration = Duration::from_secs(2);
const PROBE_TIMEOUT: Duration = Duration::from_secs(5);
const OPEN_TIMEOUT: Duration = Duration::from_secs(30);
const RECONNECT_DELAY: Duration = Duration::from_secs(2);
const MAX_BACKOFF: Duration = Duration::from_secs(2);
/// Bound of the wait for the answers ahead of a `DISCONNECT`, and how often it looks.
const LAST_ANSWERS_MAX: Duration = Duration::from_secs(2);
const LAST_ANSWERS_POLL: Duration = Duration::from_millis(10);

/// How to reach the brokers; builds a new client each time.
pub(crate) struct Connector {
    pub(crate) brokers: Vec<String>,
    pub(crate) replication_factor: i16,
    /// Largest record to deliver; 0 means no limit.
    pub(crate) max_packet_size: usize,
    #[cfg(feature = "tls")]
    pub(crate) tls: Option<Arc<rustls::ClientConfig>>,
}

impl Connector {
    fn builder(&self) -> ClientBuilder {
        let builder = ClientBuilder::new(self.brokers.clone())
            .client_id("moleculer-kafka")
            .backoff_config(BackoffConfig {
                max_backoff: MAX_BACKOFF,
                ..Default::default()
            });
        #[cfg(feature = "tls")]
        if let Some(tls) = &self.tls {
            return builder.tls_config(tls.clone());
        }
        builder
    }
}

/// How far the answers are read, for the reader of the goodbyes: a node answers and then says
/// goodbye, but each topic has a fetch of its own, and the goodbye delivered first would fail a
/// call that has its answer.
struct Answers {
    part: Arc<PartitionClient>,
    cursor: Cursor,
}

impl Answers {
    /// Waits until every answer written by now is delivered.
    async fn delivered(&self) {
        let caught_up = async {
            let Ok(latest) = self.part.get_offset(OffsetAt::Latest).await else {
                return;
            };
            while self.cursor.load(Ordering::Acquire) < latest {
                tokio::time::sleep(LAST_ANSWERS_POLL).await;
            }
        };
        let _ = tokio::time::timeout(LAST_ANSWERS_MAX, caught_up).await;
    }
}

/// The next offset to read of a topic, `-1` until the topic was read from the end.
pub(crate) type Cursor = Arc<AtomicI64>;

pub(crate) struct Session {
    pub(crate) client: Arc<Client>,
    producers: Mutex<HashMap<String, Arc<PartitionClient>>>,
    readers: Vec<JoinHandle<()>>,
}

impl Drop for Session {
    fn drop(&mut self) {
        self.stop();
    }
}

impl Session {
    /// Ends the readers, so a lost session cannot deliver what its successor reads again.
    pub(crate) fn stop(&self) {
        for reader in &self.readers {
            reader.abort();
        }
    }

    /// Connects, creates the topics and starts a reader per subscription.
    pub(crate) async fn open(
        connector: &Connector,
        subscriptions: &[(Subscription, Cursor)],
        incoming: &Incoming,
    ) -> Result<Session> {
        let client = Arc::new(connector.builder().build().await.map_err(kafka_error)?);
        let topics: Vec<_> = subscriptions.iter().map(|(s, _)| s.clone()).collect();
        create_topics(&client, &topics, connector.replication_factor).await?;
        let mut planned = Vec::with_capacity(subscriptions.len());
        for (Subscription { topic, kind }, cursor) in subscriptions {
            let part = partition(&client, topic, UnknownTopicHandling::Retry)
                .await
                .map_err(kafka_error)?;
            // The start offset is read now, so nothing sent after connect is missed.
            let latest = part
                .get_offset(OffsetAt::Latest)
                .await
                .map_err(kafka_error)?;
            let saved = cursor.load(Ordering::Acquire);
            let start = if saved < 0 {
                latest
            } else {
                let earliest = part
                    .get_offset(OffsetAt::Earliest)
                    .await
                    .map_err(kafka_error)?;
                saved.clamp(earliest, latest)
            };
            cursor.store(start, Ordering::Release);
            planned.push((part, *kind, cursor.clone()));
        }
        // Spawned only once nothing can fail or time out: a dropped handle does not stop a task.
        let answers = planned
            .iter()
            .find(|(_, kind, _)| *kind == PacketType::Response)
            .map(|(part, _, cursor)| (part.clone(), cursor.clone()));
        let readers = planned
            .into_iter()
            .map(|(part, kind, cursor)| {
                let max = connector.max_packet_size;
                let answers = answers
                    .clone()
                    .filter(|_| kind == PacketType::Disconnect)
                    .map(|(part, cursor)| Answers { part, cursor });
                tokio::spawn(read(part, kind, cursor, incoming.clone(), max, answers))
            })
            .collect();
        Ok(Session {
            client,
            producers: Mutex::default(),
            readers,
        })
    }

    /// The producer of `topic`, which must exist.
    pub(crate) async fn producer(
        &self,
        topic: &str,
    ) -> std::result::Result<Arc<PartitionClient>, KafkaError> {
        if let Some(part) = lock(&self.producers).get(topic) {
            return Ok(part.clone());
        }
        let part = partition(&self.client, topic, UnknownTopicHandling::Error).await?;
        lock(&self.producers).insert(topic.to_owned(), part.clone());
        Ok(part)
    }
}

async fn partition(
    client: &Client,
    topic: &str,
    handling: UnknownTopicHandling,
) -> std::result::Result<Arc<PartitionClient>, KafkaError> {
    let part = client.partition_client(topic, PARTITION, handling).await?;
    Ok(Arc::new(part))
}

/// Whether a failure says the brokers do not answer, as opposed to refusing a request.
pub(crate) fn unreachable(err: &KafkaError) -> bool {
    !matches!(
        err,
        KafkaError::ServerError { .. } | KafkaError::InvalidResponse(_)
    )
}

/// Delivers every record of a topic from the cursor on. A failed fetch ends the rskafka stream,
/// so it is started again from the offset after the last record. A record above
/// `max_packet_size` (0: no limit) is skipped; the fetches are capped at that size too, but a
/// broker returns a first record that is larger.
async fn read(
    part: Arc<PartitionClient>,
    kind: PacketType,
    cursor: Cursor,
    incoming: Incoming,
    max_packet_size: usize,
    answers: Option<Answers>,
) {
    loop {
        let next = cursor.load(Ordering::Acquire);
        let mut builder = StreamConsumerBuilder::new(part.clone(), StartOffset::At(next))
            .with_max_wait_ms(FETCH_MAX_WAIT_MS);
        if max_packet_size > 0 {
            let max = i32::try_from(max_packet_size).unwrap_or(i32::MAX);
            builder = builder.with_max_batch_size(max.max(2));
        }
        let mut stream = builder.build();
        while let Some(item) = stream.next().await {
            match item {
                Ok((record, _)) => {
                    if let Some(answers) = &answers {
                        answers.delivered().await;
                    }
                    if let Some(value) = record.record.value {
                        if max_packet_size > 0 && value.len() > max_packet_size {
                            tracing::warn!(
                                size = value.len(),
                                max = max_packet_size,
                                "Kafka record dropped: larger than max_packet_size"
                            );
                        } else {
                            incoming(kind, &value);
                        }
                    }
                    // After the delivery: the reader of the goodbyes goes by it.
                    cursor.store(record.offset + 1, Ordering::Release);
                }
                Err(err) => {
                    tracing::warn!(%err, "Kafka consumer error");
                    break;
                }
            }
        }
        let reached = cursor.load(Ordering::Acquire);
        // The offset may be gone (retention) or ahead of the log (topic created again).
        loop {
            tokio::time::sleep(RETRY_DELAY).await;
            let bounds = tokio::try_join!(
                part.get_offset(OffsetAt::Earliest),
                part.get_offset(OffsetAt::Latest)
            );
            if let Ok((earliest, latest)) = bounds {
                cursor.store(reached.clamp(earliest, latest), Ordering::Release);
                break;
            }
        }
    }
}

/// Everything the supervisor needs.
pub(crate) struct Watch {
    pub(crate) connector: Connector,
    pub(crate) subscriptions: Vec<(Subscription, Cursor)>,
    pub(crate) incoming: Incoming,
    pub(crate) slot: Arc<Mutex<Option<Arc<Session>>>>,
    pub(crate) cluster: Option<Cluster>,
    /// A publisher that could not reach the brokers.
    pub(crate) failed: Arc<Notify>,
}

/// Probes the brokers, and rebuilds the session when they do not answer.
pub(crate) async fn watch(watch: Watch) {
    let mut forced = false;
    loop {
        tokio::select! {
            () = tokio::time::sleep(PROBE_INTERVAL) => {}
            () = watch.failed.notified() => forced = true,
        }
        let Some(session) = lock(&watch.slot).clone() else {
            return;
        };
        if !forced && probe(&session.client).await {
            continue;
        }
        forced = false;
        session.stop();
        drop(session);
        tracing::warn!("Kafka brokers do not answer");
        if let Some(cluster) = &watch.cluster {
            cluster.connection_lost();
            cluster.transporter_error_of("publisherError", &"Kafka brokers do not answer");
        }
        loop {
            tokio::time::sleep(RECONNECT_DELAY).await;
            let opened = tokio::time::timeout(
                OPEN_TIMEOUT,
                Session::open(&watch.connector, &watch.subscriptions, &watch.incoming),
            )
            .await;
            match opened {
                Ok(Ok(session)) => {
                    *lock(&watch.slot) = Some(Arc::new(session));
                    // Publishers that failed meanwhile were about the lost session.
                    let _ = tokio::time::timeout(Duration::ZERO, watch.failed.notified()).await;
                    if let Some(cluster) = &watch.cluster {
                        cluster.reconnected();
                    }
                    break;
                }
                Ok(Err(err)) => tracing::warn!(%err, "Kafka reconnect failed"),
                Err(_) => tracing::warn!("Kafka reconnect timed out"),
            }
        }
    }
}

async fn probe(client: &Client) -> bool {
    matches!(
        tokio::time::timeout(PROBE_TIMEOUT, client.list_topics()).await,
        Ok(Ok(_))
    )
}
