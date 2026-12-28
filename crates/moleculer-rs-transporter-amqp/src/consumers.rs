//! Consumers of the queues, and the rebuild of a lost connection.

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures_util::StreamExt;
use lapin::{
    Channel, Connection, Consumer,
    message::Delivery,
    options::{BasicAckOptions, BasicConsumeOptions, BasicQosOptions},
    types::FieldTable,
};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Incoming, PacketType, Result, Subscription,
    receive_tracked,
};
use tokio::{
    sync::watch,
    time::{Instant, timeout},
};

use crate::{
    Balanced, State, Target, amqp_error,
    open::open,
    queues::{bind_exchange, declare_balanced_queue, declare_queue, targeted},
};

/// How often the connection is checked, and the wait between reconnect attempts.
const WATCH_INTERVAL: Duration = Duration::from_secs(1);
const RECONNECT_DELAY: Duration = Duration::from_secs(5);
const DISCONNECT_WAIT: Duration = Duration::from_secs(2);
/// A `DISCONNECT` is delivered once no answer has come for this long, and at the latest after
/// [`LAST_ANSWERS_MAX`].
const LAST_ANSWERS_QUIET: Duration = Duration::from_millis(50);
const LAST_ANSWERS_MAX: Duration = Duration::from_millis(500);

/// A running consumer.
pub(crate) struct Consumed {
    pub(crate) tag: String,
    /// Set before this node cancels the consumer itself.
    pub(crate) cancelled: Arc<AtomicBool>,
}

/// What the consumers of one connection share.
#[derive(Clone)]
pub(crate) struct Shared {
    pub(crate) incoming: Incoming,
    cluster: Option<Cluster>,
    /// Largest message to deliver; 0 means no limit.
    max_packet_size: usize,
    /// Set if a consumer ends on its own, e.g. the broker cancels it because the queue was
    /// deleted.
    pub(crate) lost: Arc<AtomicBool>,
    pub(crate) unacked: Arc<Unacked>,
}

/// The messages whose handlers still run.
#[derive(Default)]
pub(crate) struct Unacked {
    count: watch::Sender<usize>,
    /// Set when the connection is about to close. A handler done after that could not send its
    /// answer, so its message stays unacknowledged and the broker delivers it again.
    closed: AtomicBool,
}

impl Unacked {
    /// Acknowledges a message once it is handled.
    fn ack_after(self: Arc<Self>, handled: BoxFuture<()>, mut delivery: Delivery) {
        // Only its tag is needed from here on.
        delivery.data = Vec::new();
        self.count.send_modify(|n| *n += 1);
        tokio::spawn(async move {
            handled.await;
            if !self.closed.load(Ordering::Acquire) {
                let _ = delivery.ack(BasicAckOptions::default()).await;
            }
            self.count.send_modify(|n| *n -= 1);
        });
    }

    /// Waits up to `wait` for the handlers still running, and leaves the messages of the others
    /// to the broker.
    pub(crate) async fn close(&self, wait: Duration) {
        let mut count = self.count.subscribe();
        let _ = tokio::time::timeout(wait, count.wait_for(|n| *n == 0)).await;
        self.closed.store(true, Ordering::Release);
    }
}

impl Shared {
    /// Whether `delivery` is above the limit; says so when it is.
    fn too_large(&self, queue: &str, delivery: &Delivery) -> bool {
        let max = self.max_packet_size;
        let over = max > 0 && delivery.data.len() > max;
        if over {
            tracing::warn!(
                queue = %queue,
                size = delivery.data.len(),
                max,
                "AMQP message dropped: larger than max_packet_size"
            );
        }
        over
    }
}

async fn subscribe(channel: &Channel, queue: &str, no_ack: bool) -> Result<Consumer> {
    let options = BasicConsumeOptions {
        no_ack,
        ..Default::default()
    };
    channel
        .basic_consume(queue.into(), "".into(), options, FieldTable::default())
        .await
        .map_err(amqp_error)
}

/// One task for `RES` and `DISCONNECT`: a node answers and then says goodbye, and the goodbye
/// handled first would fail a call that has its answer. The broker does not keep the order of
/// two queues, so the goodbye waits until the answers go quiet.
fn read_replies(
    (mut responses, response_queue): (Consumer, String),
    (mut disconnects, disconnect_queue): (Consumer, String),
    shared: Shared,
) {
    let response = move |shared: &Shared, delivery: Delivery| {
        if !shared.too_large(&response_queue, &delivery) {
            (shared.incoming)(PacketType::Response, &delivery.data);
        }
    };
    tokio::spawn(async move {
        loop {
            tokio::select! {
                next = responses.next() => {
                    let Some(Ok(delivery)) = next else { break };
                    response(&shared, delivery);
                }
                next = disconnects.next() => {
                    let Some(Ok(goodbye)) = next else { break };
                    let until = Instant::now() + LAST_ANSWERS_MAX;
                    loop {
                        let left = until.saturating_duration_since(Instant::now());
                        let wait = left.min(LAST_ANSWERS_QUIET);
                        let next = timeout(wait, responses.next()).await;
                        let Ok(Some(Ok(delivery))) = next else { break };
                        response(&shared, delivery);
                        if left.is_zero() {
                            break;
                        }
                    }
                    if !shared.too_large(&disconnect_queue, &goodbye) {
                        (shared.incoming)(PacketType::Disconnect, &goodbye.data);
                    }
                }
            }
        }
        // Never cancelled by this node.
        shared.lost.store(true, Ordering::Release);
    });
}

/// Consumes `queue`, handing every message to `incoming`. With `ack` a message is acknowledged
/// once it is handled; one that is too large is acknowledged and dropped.
pub(crate) async fn consume(
    channel: &Channel,
    queue: &str,
    kind: PacketType,
    ack: bool,
    shared: Shared,
) -> Result<Consumed> {
    let mut consumer = subscribe(channel, queue, !ack).await?;
    let tag = consumer.tag().to_string();
    let queue = queue.to_owned();
    let cancelled = Arc::new(AtomicBool::new(false));
    let ours = cancelled.clone();
    tokio::spawn(async move {
        if let (true, Some(cluster)) = (ack, &shared.cluster) {
            // The queue may hold requests already.
            cluster.until_connected().await;
        }
        while let Some(Ok(delivery)) = consumer.next().await {
            if !shared.too_large(&queue, &delivery) {
                if !ack {
                    (shared.incoming)(kind, &delivery.data);
                } else if let Some(handled) =
                    receive_tracked(&shared.incoming, kind, &delivery.data)
                {
                    shared.unacked.clone().ack_after(handled, delivery);
                    continue;
                }
            }
            if ack {
                let _ = delivery.ack(BasicAckOptions::default()).await;
            }
        }
        if !ours.load(Ordering::Acquire) {
            shared.lost.store(true, Ordering::Release);
        }
    });
    Ok(Consumed { tag, cancelled })
}

/// Declares and consumes the `disable_balancer` queues, handing each consumer to `keep` as soon
/// as it runs, so that a later failure does not lose the ones before it.
pub(crate) async fn consume_balanced(
    channel: &Channel,
    target: &Target,
    subscriptions: &[BalancedSubscription],
    shared: &Shared,
    mut keep: impl FnMut(Consumed) + Send,
) -> Result<()> {
    for BalancedSubscription { topic, kind, .. } in subscriptions {
        declare_balanced_queue(channel, topic, *kind, &target.queues).await?;
        keep(consume(channel, topic, *kind, true, shared.clone()).await?);
    }
    Ok(())
}

/// Opens the connection and consumes the queues of `subscriptions`.
pub(crate) async fn establish(
    target: &Target,
    subscriptions: Vec<Subscription>,
    incoming: Incoming,
    cluster: Option<Cluster>,
) -> Result<State> {
    let connection = open(target).await?;
    let shared = Shared {
        incoming,
        cluster,
        max_packet_size: target.max_packet_size,
        lost: Arc::default(),
        unacked: Arc::default(),
    };
    match consume_all(&connection, target, &subscriptions, &shared).await {
        Ok((channel, bindings)) => Ok(State {
            connection,
            channel,
            prefix_len: target.prefix_len,
            shared,
            bindings,
            balanced: Vec::new(),
            subscriptions,
        }),
        Err(err) => {
            // The consumers started so far must not keep a half built connection alive.
            let _ = connection.close(200, "bye".into()).await;
            Err(err)
        }
    }
}

type Bound = (Channel, Vec<(String, String)>);

async fn consume_all(
    connection: &Connection,
    target: &Target,
    subscriptions: &[Subscription],
    shared: &Shared,
) -> Result<Bound> {
    let channel = connection.create_channel().await.map_err(amqp_error)?;
    channel
        .basic_qos(target.prefetch, BasicQosOptions::default())
        .await
        .map_err(amqp_error)?;
    let mut bindings = Vec::new();
    let (mut responses, mut disconnects) = (None, None);
    for Subscription { topic, kind } in subscriptions {
        let queue = if targeted(topic, target.prefix_len) {
            topic.clone()
        } else {
            // Own queue of a broadcast: the node id is the tail of the name.
            let queue = format!("{topic}.{}", target.node);
            bind_exchange(&channel, topic, &queue, *kind, &target.queues).await?;
            bindings.push((queue.clone(), topic.clone()));
            queue
        };
        declare_queue(&channel, &queue, *kind, &target.queues).await?;
        match kind {
            PacketType::Response => responses = Some(queue),
            PacketType::Disconnect => disconnects = Some(queue),
            _ => {
                let ack = *kind == PacketType::Request;
                consume(&channel, &queue, *kind, ack, shared.clone()).await?;
            }
        }
    }
    match (responses, disconnects) {
        (Some(responses), Some(disconnects)) => {
            let answers = subscribe(&channel, &responses, true).await?;
            let goodbyes = subscribe(&channel, &disconnects, true).await?;
            read_replies(
                (answers, responses),
                (goodbyes, disconnects),
                shared.clone(),
            );
        }
        // One without the other has no order to keep.
        (Some(queue), None) => {
            consume(
                &channel,
                &queue,
                PacketType::Response,
                false,
                shared.clone(),
            )
            .await?;
        }
        (None, Some(queue)) => {
            consume(
                &channel,
                &queue,
                PacketType::Disconnect,
                false,
                shared.clone(),
            )
            .await?;
        }
        (None, None) => {}
    }
    Ok((channel, bindings))
}

/// A new connection with every consumer, the balanced ones included.
async fn rebuild(
    target: &Target,
    subscriptions: Vec<Subscription>,
    incoming: Incoming,
    cluster: Option<Cluster>,
    balanced: &Balanced,
    slot: &Mutex<Option<State>>,
) -> Result<()> {
    let mut state = establish(target, subscriptions, incoming, cluster).await?;
    // Held until the state is in place, so `subscribe_balanced` works on the old or the new one.
    let _apply = balanced.apply.lock().await;
    let wanted = balanced.wanted().clone();
    let mut consumers = Vec::with_capacity(wanted.len());
    let consumed = consume_balanced(&state.channel, target, &wanted, &state.shared, |c| {
        consumers.push(c)
    })
    .await;
    if let Err(err) = consumed {
        let _ = state.connection.close(200, "bye".into()).await;
        return Err(err);
    }
    state.balanced = consumers;
    let old = slot
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .replace(state);
    if let Some(old) = old {
        // A connection that is still up (channel lost) is closed with its consumers.
        let _ =
            tokio::time::timeout(DISCONNECT_WAIT, old.connection.close(200, "bye".into())).await;
    }
    Ok(())
}

/// Reports a closed connection or channel and rebuilds the connection, consumers included,
/// until it works. A broker closes the channel alone for a refused message, e.g. a too large one.
pub(crate) async fn watch(
    target: Target,
    slot: Arc<Mutex<Option<State>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
    balanced: Arc<Balanced>,
) {
    let lock = || slot.lock().unwrap_or_else(|e| e.into_inner());
    loop {
        tokio::time::sleep(WATCH_INTERVAL).await;
        let broken = lock().as_ref().and_then(|s| {
            let connection = s.connection.status();
            match (connection.connected(), s.channel.status().connected()) {
                (true, true) if s.shared.lost.load(Ordering::Acquire) => {
                    Some(("failedChannel", "AMQP consumer cancelled by the broker"))
                }
                (true, true) => None,
                (true, false) => Some(("failedChannel", "AMQP channel closed")),
                _ if connection.errored() => Some(("failedConnection", "AMQP connection error")),
                _ => Some(("", "")),
            }
        });
        let Some((kind, reason)) = broken else {
            continue;
        };
        let cluster = cluster.lock().unwrap_or_else(|e| e.into_inner()).clone();
        if let Some(cluster) = &cluster {
            cluster.connection_lost();
            if !kind.is_empty() {
                cluster.transporter_error_of(kind, &reason);
            }
        }
        loop {
            tokio::time::sleep(RECONNECT_DELAY).await;
            let Some((subs, incoming)) = lock()
                .as_ref()
                .map(|s| (s.subscriptions.clone(), s.shared.incoming.clone()))
            else {
                return;
            };
            match rebuild(&target, subs, incoming, cluster.clone(), &balanced, &slot).await {
                Ok(()) => {
                    if let Some(cluster) = &cluster {
                        cluster.reconnected();
                    }
                    break;
                }
                Err(err) => {
                    tracing::warn!(%err, "AMQP reconnect failed");
                    if let Some(cluster) = &cluster {
                        cluster.transporter_error_of("failedConnection", &err);
                    }
                }
            }
        }
    }
}
