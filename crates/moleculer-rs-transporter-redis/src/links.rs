//! The pub and sub connections of the transporter, for one Redis server or a Redis Cluster.
//! Both report lost and restored connections to the broker, as Moleculer's `close` handlers.

use std::{
    collections::HashMap,
    future::Future,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use futures_util::{StreamExt, future::OptionFuture};
use moleculer_rs_core::{Cluster, Incoming, PacketType, Result, Subscription};
use redis::{
    ProtocolVersion, PushInfo, PushKind, Value,
    aio::{ConnectionManager, PubSubSink, PubSubStream},
    cluster::ClusterClientBuilder,
    cluster_async::ClusterConnection,
};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::redis_error;

/// The node table of the broker, set by `attach`.
pub(crate) type Attached = Arc<OnceLock<Cluster>>;

/// A connection that stayed up this long starts the retry back-off over; one that dropped
/// sooner keeps it, so a server that closes us at once does not make the node flap.
const STABLE: Duration = Duration::from_secs(10);

/// The pub/sub connection is pinged this often: a half-open one delivers nothing and never
/// closes by itself.
const PING_EVERY: Duration = Duration::from_secs(10);

/// How long a ping or a new subscription may take before the connection counts as dead.
const PUBSUB_TIMEOUT: Duration = Duration::from_secs(30);

/// ioredis' default `retryStrategy`: `min(times * 50, 2000)` ms.
fn retry_delay(attempt: u64) -> Duration {
    Duration::from_millis(((attempt + 1) * 50).min(2000))
}

pub(crate) struct Link {
    pub publisher: Publisher,
    pub reader: JoinHandle<()>,
}

#[derive(Clone)]
pub(crate) enum Publisher {
    Single(ConnectionManager),
    Cluster(ClusterConnection),
}

impl Publisher {
    pub async fn publish(&mut self, topic: String, data: Vec<u8>) -> redis::RedisResult<()> {
        let mut cmd = redis::cmd("PUBLISH");
        cmd.arg(topic).arg(data);
        match self {
            Self::Single(c) => cmd.query_async(c).await,
            Self::Cluster(c) => cmd.query_async(c).await,
        }
    }

    async fn ping(&mut self) -> redis::RedisResult<()> {
        let cmd = redis::cmd("PING");
        match self {
            Self::Single(c) => cmd.query_async::<()>(c).await,
            Self::Cluster(c) => cmd.query_async::<()>(c).await,
        }
    }
}

fn lost(attached: &Attached) {
    if let Some(cluster) = attached.get() {
        cluster.connection_lost();
    }
}

fn reconnected(attached: &Attached) {
    if let Some(cluster) = attached.get() {
        cluster.reconnected();
    }
}

fn topics_and_kinds(subs: Vec<Subscription>) -> (Vec<String>, HashMap<String, PacketType>) {
    let topics = subs.iter().map(|s| s.topic.clone()).collect();
    (
        topics,
        subs.into_iter().map(|s| (s.topic, s.kind)).collect(),
    )
}

/// Whether a message of `size` bytes is over `max` (0: no limit); it is then logged.
fn too_large(topic: &str, size: usize, max: usize) -> bool {
    let over = max > 0 && size > max;
    if over {
        tracing::warn!(
            topic,
            size,
            max,
            "Redis message dropped: larger than max_packet_size"
        );
    }
    over
}

/// One server: a reconnecting publisher and a dedicated pub/sub connection that is opened
/// again, with all topics, when it closes. A message above `max_packet_size` (0: no limit) is
/// dropped.
pub(crate) async fn connect_single(
    client: redis::Client,
    subs: Vec<Subscription>,
    incoming: Incoming,
    attached: Attached,
    max_packet_size: usize,
) -> Result<Link> {
    let publisher = ConnectionManager::new(client.clone())
        .await
        .map_err(redis_error)?;
    let (topics, kinds) = topics_and_kinds(subs);
    let (mut sink, mut messages) = subscribe_single(&client, &topics).await?;
    let mut check = Publisher::Single(publisher.clone());
    let reader = tokio::spawn(async move {
        let mut attempt = 0;
        loop {
            let up_since = Instant::now();
            let mut dead = std::pin::pin!(unanswered(sink));
            loop {
                let msg = tokio::select! {
                    msg = messages.next() => msg,
                    () = &mut dead => None,
                };
                let Some(msg) = msg else { break };
                if let Some(kind) = kinds.get(msg.get_channel_name()) {
                    let data = msg.get_payload_bytes();
                    if !too_large(msg.get_channel_name(), data.len(), max_packet_size) {
                        incoming(*kind, data);
                    }
                }
            }
            lost(&attached);
            if up_since.elapsed() >= STABLE {
                attempt = 0;
            }
            (sink, messages) = loop {
                sleep(retry_delay(attempt)).await;
                attempt += 1;
                if let (Ok(m), Ok(())) =
                    (subscribe_single(&client, &topics).await, check.ping().await)
                {
                    break m;
                }
            };
            reconnected(&attached);
        }
    });
    Ok(Link {
        publisher: Publisher::Single(publisher),
        reader,
    })
}

/// Returns once the server no longer answers PING on the pub/sub connection. An error reply,
/// e.g. from an ACL, is an answer too.
async fn unanswered(mut sink: PubSubSink) {
    loop {
        sleep(PING_EVERY).await;
        match timeout(PUBSUB_TIMEOUT, sink.ping::<Value>()).await {
            Ok(Ok(_)) => {}
            Ok(Err(err)) if !err.is_io_error() => {}
            _ => return,
        }
    }
}

/// SUBSCRIBE is confirmed by the server, so all topics are live before the first DISCOVER.
async fn subscribe_single(
    client: &redis::Client,
    topics: &[String],
) -> Result<(PubSubSink, PubSubStream)> {
    // The client library sets no time limit on either step.
    let subscribed = async {
        let mut pubsub = client.get_async_pubsub().await?;
        for topic in topics {
            pubsub.subscribe(topic).await?;
        }
        Ok::<_, redis::RedisError>(pubsub.split())
    };
    timeout(PUBSUB_TIMEOUT, subscribed)
        .await
        .map_err(|_| redis_error("subscribing timed out"))?
        .map_err(redis_error)
}

/// A cluster client builder for `nodes`, with the CA and client certificate of `tls` when given.
pub(crate) fn cluster_builder(
    nodes: &[String],
    #[cfg(feature = "tls")] tls: &crate::tls::TlsFiles,
) -> Result<ClusterClientBuilder> {
    if nodes.is_empty() {
        return Err(redis_error("No nodes defined for cluster"));
    }
    let builder = ClusterClientBuilder::new(nodes.to_vec());
    #[cfg(feature = "tls")]
    if let Some(certs) = tls.certs()? {
        if !nodes.iter().all(|n| crate::tls::is_tls_url(n)) {
            return Err(crate::tls::plaintext_error());
        }
        return Ok(builder.certs(certs));
    }
    Ok(builder)
}

/// A cluster: PUBLISH reaches every node, so each topic is subscribed on the node that owns its
/// slot, over RESP3 (the cluster connection delivers messages as push values and subscribes
/// again by itself after a reconnect).
pub(crate) async fn connect_cluster(
    builder: impl Fn() -> Result<ClusterClientBuilder>,
    subs: Vec<Subscription>,
    incoming: Incoming,
    attached: Attached,
    max_packet_size: usize,
) -> Result<Link> {
    let (tx, mut rx) = mpsc::unbounded_channel::<PushInfo>();
    let sub_client = builder()?
        .use_protocol(ProtocolVersion::RESP3)
        .push_sender(tx)
        .build()
        .map_err(redis_error)?;
    let pub_client = builder()?.build().map_err(redis_error)?;
    let mut sub = sub_client
        .get_async_connection()
        .await
        .map_err(redis_error)?;
    let publisher = pub_client
        .get_async_connection()
        .await
        .map_err(redis_error)?;
    let (topics, kinds) = topics_and_kinds(subs);
    for topic in &topics {
        sub.subscribe(topic).await.map_err(redis_error)?;
    }
    let check = Publisher::Cluster(publisher.clone());
    let reader = tokio::spawn(async move {
        // The retries so far, which the restoring future hands back when it is done.
        let mut attempt = 0;
        let mut up_since = Instant::now();
        let mut restoring: Option<std::pin::Pin<Box<dyn Future<Output = u64> + Send>>> = None;
        loop {
            tokio::select! {
                push = rx.recv() => {
                    let Some(push) = push else { break };
                    match push.kind {
                        PushKind::Message => {
                            if let [Value::BulkString(channel), Value::BulkString(data)] = &push.data[..]
                                && let Some((topic, kind)) = std::str::from_utf8(channel)
                                    .ok()
                                    .and_then(|c| kinds.get(c).map(|k| (c, k)))
                                && !too_large(topic, data.len(), max_packet_size)
                            {
                                incoming(*kind, data);
                            }
                        }
                        PushKind::Disconnection if restoring.is_none() => {
                            lost(&attached);
                            if up_since.elapsed() >= STABLE {
                                attempt = 0;
                            }
                            let (mut sub, mut check, topics) = (sub.clone(), check.clone(), topics.clone());
                            let mut tries = attempt;
                            restoring = Some(Box::pin(async move {
                                loop {
                                    sleep(retry_delay(tries)).await;
                                    tries += 1;
                                    if check.ping().await.is_ok() && subscribe_all(&mut sub, &topics).await {
                                        return tries;
                                    }
                                }
                            }));
                        }
                        _ => {}
                    }
                }
                Some(tries) = OptionFuture::from(restoring.as_mut()) => {
                    restoring = None;
                    attempt = tries;
                    up_since = Instant::now();
                    reconnected(&attached);
                }
            }
        }
    });
    Ok(Link {
        publisher: Publisher::Cluster(publisher),
        reader,
    })
}

async fn subscribe_all(sub: &mut ClusterConnection, topics: &[String]) -> bool {
    for topic in topics {
        if sub.subscribe(topic).await.is_err() {
            return false;
        }
    }
    true
}
