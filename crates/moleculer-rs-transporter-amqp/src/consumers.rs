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
    Channel, Connection,
    options::{BasicAckOptions, BasicConsumeOptions, BasicQosOptions},
    types::FieldTable,
};
use moleculer_rs_core::{
    BalancedSubscription, Cluster, Incoming, PacketType, Result, Subscription,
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

/// A running consumer.
pub(crate) struct Consumed {
    pub(crate) tag: String,
    /// Set before this node cancels the consumer itself.
    pub(crate) cancelled: Arc<AtomicBool>,
}

/// Consumes `queue`, handing every message to `incoming`. A message above `max_packet_size`
/// (0: no limit) is acknowledged and dropped. `lost` is set if the consumer ends on its own,
/// e.g. the broker cancels it because the queue was deleted.
pub(crate) async fn consume(
    channel: &Channel,
    queue: &str,
    kind: PacketType,
    ack: bool,
    max_packet_size: usize,
    incoming: Incoming,
    lost: Arc<AtomicBool>,
) -> Result<Consumed> {
    let options = BasicConsumeOptions {
        no_ack: !ack,
        ..Default::default()
    };
    let mut consumer = channel
        .basic_consume(queue.into(), "".into(), options, FieldTable::default())
        .await
        .map_err(amqp_error)?;
    let tag = consumer.tag().to_string();
    let queue = queue.to_owned();
    let cancelled = Arc::new(AtomicBool::new(false));
    let ours = cancelled.clone();
    tokio::spawn(async move {
        while let Some(Ok(delivery)) = consumer.next().await {
            if max_packet_size > 0 && delivery.data.len() > max_packet_size {
                tracing::warn!(
                    queue = %queue,
                    size = delivery.data.len(),
                    max = max_packet_size,
                    "AMQP message dropped: larger than max_packet_size"
                );
            } else {
                incoming(kind, &delivery.data);
            }
            if ack {
                let _ = delivery.ack(BasicAckOptions::default()).await;
            }
        }
        if !ours.load(Ordering::Acquire) {
            lost.store(true, Ordering::Release);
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
    incoming: &Incoming,
    lost: &Arc<AtomicBool>,
    mut keep: impl FnMut(Consumed) + Send,
) -> Result<()> {
    let max = target.max_packet_size;
    for BalancedSubscription { topic, kind, .. } in subscriptions {
        declare_balanced_queue(channel, topic, *kind, &target.queues).await?;
        let incoming = incoming.clone();
        keep(consume(channel, topic, *kind, true, max, incoming, lost.clone()).await?);
    }
    Ok(())
}

/// Opens the connection and consumes the queues of `subscriptions`.
pub(crate) async fn establish(
    target: &Target,
    subscriptions: Vec<Subscription>,
    incoming: Incoming,
) -> Result<State> {
    let connection = open(target).await?;
    let lost = Arc::new(AtomicBool::new(false));
    match consume_all(&connection, target, &subscriptions, &incoming, &lost).await {
        Ok((channel, bindings)) => Ok(State {
            connection,
            channel,
            prefix_len: target.prefix_len,
            incoming,
            bindings,
            balanced: Vec::new(),
            lost,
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
    incoming: &Incoming,
    lost: &Arc<AtomicBool>,
) -> Result<Bound> {
    let channel = connection.create_channel().await.map_err(amqp_error)?;
    channel
        .basic_qos(target.prefetch, BasicQosOptions::default())
        .await
        .map_err(amqp_error)?;
    let mut bindings = Vec::new();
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
        let ack = *kind == PacketType::Request;
        let max = target.max_packet_size;
        let (incoming, lost) = (incoming.clone(), lost.clone());
        consume(&channel, &queue, *kind, ack, max, incoming, lost).await?;
    }
    Ok((channel, bindings))
}

/// A new connection with every consumer, the balanced ones included.
async fn rebuild(
    target: &Target,
    subscriptions: Vec<Subscription>,
    incoming: Incoming,
    balanced: &Balanced,
    slot: &Mutex<Option<State>>,
) -> Result<()> {
    let mut state = establish(target, subscriptions, incoming).await?;
    // Held until the state is in place, so `subscribe_balanced` works on the old or the new one.
    let _apply = balanced.apply.lock().await;
    let wanted = balanced.wanted().clone();
    let mut consumers = Vec::with_capacity(wanted.len());
    let consumed = consume_balanced(
        &state.channel,
        target,
        &wanted,
        &state.incoming,
        &state.lost,
        |c| consumers.push(c),
    )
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
                (true, true) if s.lost.load(Ordering::Acquire) => {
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
                .map(|s| (s.subscriptions.clone(), s.incoming.clone()))
            else {
                return;
            };
            match rebuild(&target, subs, incoming, &balanced, &slot).await {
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
