//! The pub and sub connections of the transporter, for one Redis server or a Redis Cluster.
//! Both report lost and restored connections to the broker, as Moleculer's `close` handlers.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    time::{Duration, Instant},
};

use futures_util::{StreamExt, future::OptionFuture};
use moleculer_rs_core::{Cluster, Incoming, PacketType, Result, Subscription};
use redis::{
    ProtocolVersion, PushInfo, PushKind, Value,
    aio::{PubSubSink, PubSubStream},
    cluster::ClusterClientBuilder,
    cluster_async::ClusterConnection,
};
use tokio::{
    sync::mpsc,
    task::JoinHandle,
    time::{sleep, timeout},
};

use crate::{
    publisher::{
        ANSWER_TIMEOUT, CONNECT_TIMEOUT, Conn, PING_EVERY, Publisher, Source, unanswering,
    },
    redis_error,
};

/// The node table of the broker, set by `attach`.
pub(crate) type Attached = Arc<OnceLock<Cluster>>;

/// A connection that stayed up this long starts the retry back-off over; one that dropped
/// sooner keeps it, so a server that closes us at once does not make the node flap.
const STABLE: Duration = Duration::from_secs(10);

/// ioredis' default `retryStrategy`: `min(times * 50, 2000)` ms.
fn retry_delay(attempt: u64) -> Duration {
    Duration::from_millis(((attempt + 1) * 50).min(2000))
}

pub(crate) struct Link {
    pub publisher: Publisher,
    pub reader: JoinHandle<()>,
}

/// A `$transporter.error` with the JS error `type`.
fn report(attached: &Attached, kind: &str, err: &dyn std::fmt::Display) {
    if let Some(cluster) = attached.get() {
        cluster.transporter_error_of(kind, err);
    }
}

fn lost(attached: &Attached) {
    report(attached, "consumerError", &"Redis: connection lost");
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

/// Whether a message of `size` bytes is over `max` (0: no limit); it is then reported.
fn too_large(attached: &Attached, topic: &str, size: usize, max: usize) -> bool {
    let over = max > 0 && size > max;
    if over {
        tracing::warn!(
            topic,
            size,
            max,
            "Redis message dropped: larger than max_packet_size"
        );
        let err = format!("message on {topic} dropped: {size} bytes, max_packet_size {max}");
        report(attached, "messageTooLarge", &err);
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
    let source = Source::Single(Box::new(client.clone()));
    let opened = source.open().await.map_err(redis_error);
    let publisher =
        Publisher::new(opened.inspect_err(|err| report(&attached, "publisherError", err))?);
    let (topics, kinds) = topics_and_kinds(subs);
    let subscribed = subscribe_single(&client, &topics).await;
    let (mut sink, mut messages) =
        subscribed.inspect_err(|err| report(&attached, "consumerError", err))?;
    let check = publisher.clone();
    let on_replace = attached.clone();
    let reading = async move {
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
                    let topic = msg.get_channel_name();
                    if !too_large(&attached, topic, data.len(), max_packet_size) {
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
                if let (Ok(m), Ok(())) = (
                    subscribe_single(&client, &topics).await,
                    check.conn().ping().await,
                ) {
                    break m;
                }
            };
            reconnected(&attached);
        }
    };
    Ok(spawn(publisher, source, on_replace, reading))
}

/// The task of a link: `reading` beside the replacement of a dead publisher.
fn spawn(
    publisher: Publisher,
    source: Source,
    attached: Attached,
    reading: impl Future<Output = ()> + Send + 'static,
) -> Link {
    let keeping = publisher.clone().keep_alive(source, move || {
        let err = "Redis: the publishing connection does not answer";
        report(&attached, "publisherError", &err);
    });
    let reader = tokio::spawn(async move {
        tokio::select! {
            () = reading => {}
            () = keeping => {}
        }
    });
    Link { publisher, reader }
}

/// Returns once the server no longer answers PING on the pub/sub connection. An error reply,
/// e.g. from an ACL, is an answer too.
async fn unanswered(mut sink: PubSubSink) {
    loop {
        sleep(PING_EVERY).await;
        match timeout(ANSWER_TIMEOUT, sink.ping::<Value>()).await {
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
    timeout(ANSWER_TIMEOUT, subscribed)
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
    // Without a response timeout a command on a half-open connection waits for ever.
    let builder = ClusterClientBuilder::new(nodes.to_vec())
        .response_timeout(ANSWER_TIMEOUT)
        .connection_timeout(CONNECT_TIMEOUT);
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
/// again by itself after a reconnect). A half-open connection to a node reports nothing, so the
/// whole subscriber is then opened again.
pub(crate) async fn connect_cluster(
    builder: impl Fn() -> Result<ClusterClientBuilder> + Send + 'static,
    subs: Vec<Subscription>,
    incoming: Incoming,
    attached: Attached,
    max_packet_size: usize,
) -> Result<Link> {
    let source = Source::Cluster(Box::new(builder()?.build().map_err(redis_error)?));
    let (topics, kinds) = topics_and_kinds(subs);
    let subscribed = subscribe_cluster(builder()?, &topics).await;
    let (mut sub, mut rx) =
        subscribed.inspect_err(|err| report(&attached, "consumerError", err))?;
    let opened = source.open().await.map_err(redis_error);
    let publisher =
        Publisher::new(opened.inspect_err(|err| report(&attached, "publisherError", err))?);
    let check = publisher.clone();
    let on_replace = attached.clone();
    let reading = async move {
        // The retries so far, which the restoring future hands back when it is done.
        let mut attempt = 0;
        let mut up_since = Instant::now();
        loop {
            let mut restoring: Option<Pin<Box<dyn Future<Output = u64> + Send>>> = None;
            {
                let mut dead = std::pin::pin!(unanswering(Conn::Cluster(sub.clone())));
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
                                        && !too_large(&attached, topic, data.len(), max_packet_size)
                                    {
                                        incoming(*kind, data);
                                    }
                                }
                                PushKind::Disconnection if restoring.is_none() => {
                                    lost(&attached);
                                    if up_since.elapsed() >= STABLE {
                                        attempt = 0;
                                    }
                                    let (mut sub, check, topics) = (sub.clone(), check.clone(), topics.clone());
                                    let mut tries = attempt;
                                    restoring = Some(Box::pin(async move {
                                        loop {
                                            sleep(retry_delay(tries)).await;
                                            tries += 1;
                                            if check.conn().ping().await.is_ok()
                                                && subscribe_all(&mut sub, &topics).await
                                            {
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
                        () = &mut dead => break,
                    }
                }
            }
            if restoring.take().is_none() {
                lost(&attached);
                if up_since.elapsed() >= STABLE {
                    attempt = 0;
                }
            }
            // Closed first: its other nodes would deliver every message a second time.
            drop(sub);
            (sub, rx) = loop {
                sleep(retry_delay(attempt)).await;
                attempt += 1;
                if let Ok(builder) = builder()
                    && let Ok(subscribed) = subscribe_cluster(builder, &topics).await
                {
                    break subscribed;
                }
            };
            up_since = Instant::now();
            reconnected(&attached);
        }
    };
    Ok(spawn(publisher, source, on_replace, reading))
}

/// A new subscriber of all topics, with the channel its messages arrive on.
async fn subscribe_cluster(
    builder: ClusterClientBuilder,
    topics: &[String],
) -> Result<(ClusterConnection, mpsc::UnboundedReceiver<PushInfo>)> {
    let (tx, rx) = mpsc::unbounded_channel();
    let client = builder
        .use_protocol(ProtocolVersion::RESP3)
        .push_sender(tx)
        .build()
        .map_err(redis_error)?;
    let mut sub = client.get_async_connection().await.map_err(redis_error)?;
    for topic in topics {
        sub.subscribe(topic).await.map_err(redis_error)?;
    }
    Ok((sub, rx))
}

async fn subscribe_all(sub: &mut ClusterConnection, topics: &[String]) -> bool {
    for topic in topics {
        if sub.subscribe(topic).await.is_err() {
            return false;
        }
    }
    true
}
