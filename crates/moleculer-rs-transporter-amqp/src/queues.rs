//! Exchanges and queues, declared like the JS transporter does.

use lapin::{
    Channel, ExchangeKind,
    options::{ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions},
    types::{AMQPValue, FieldTable},
};
use moleculer_rs_core::{PacketType, Result};

use super::amqp_error;

/// Idle queues expire after this long by default (JS `autoDeleteQueues`), in milliseconds.
const QUEUE_EXPIRES_MS: u32 = 2 * 60 * 1000;

/// The queue arguments the options change.
#[derive(Debug, Clone, Copy)]
pub(crate) struct QueueConfig {
    /// `x-expires` of idle queues (JS `autoDeleteQueues`); `None`: they never expire.
    pub(crate) expires_ms: Option<u32>,
    /// `x-message-ttl` of event queues (JS `eventTimeToLive`).
    pub(crate) event_ttl_ms: Option<u32>,
    /// `x-message-ttl` of heartbeat queues (JS `heartbeatTimeToLive`).
    pub(crate) heartbeat_ttl_ms: Option<u32>,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            expires_ms: Some(QUEUE_EXPIRES_MS),
            event_ttl_ms: None,
            heartbeat_ttl_ms: None,
        }
    }
}

/// Topics are `PREFIX.CMD` (broadcast) or `PREFIX.CMD.rest` (targeted or balanced); the prefix
/// is `prefix_len` long and holds a dot when the namespace does.
pub(crate) fn targeted(topic: &str, prefix_len: usize) -> bool {
    topic
        .get(prefix_len + 1..)
        .is_some_and(|rest| rest.contains('.'))
}

pub(crate) async fn bind_exchange(
    channel: &Channel,
    exchange: &str,
    queue: &str,
    kind: PacketType,
    config: &QueueConfig,
) -> Result<()> {
    let options = ExchangeDeclareOptions {
        durable: true,
        ..Default::default()
    };
    channel
        .exchange_declare(
            exchange.into(),
            ExchangeKind::Fanout,
            options,
            FieldTable::default(),
        )
        .await
        .map_err(amqp_error)?;
    declare_queue(channel, queue, kind, config).await?;
    channel
        .queue_bind(
            queue.into(),
            exchange.into(),
            "".into(),
            QueueBindOptions::default(),
            FieldTable::default(),
        )
        .await
        .map_err(amqp_error)
}

/// Queue options by packet type, as in the JS `_getQueueOptions`.
pub(crate) async fn declare_queue(
    channel: &Channel,
    queue: &str,
    kind: PacketType,
    config: &QueueConfig,
) -> Result<()> {
    declare(channel, queue, kind, false, config).await
}

/// A `REQB` or `EVENTB` queue of `disable_balancer`: balanced request queues never expire.
pub(crate) async fn declare_balanced_queue(
    channel: &Channel,
    queue: &str,
    kind: PacketType,
    config: &QueueConfig,
) -> Result<()> {
    declare(channel, queue, kind, true, config).await
}

async fn declare(
    channel: &Channel,
    queue: &str,
    kind: PacketType,
    balanced: bool,
    config: &QueueConfig,
) -> Result<()> {
    // Requests and responses of a node, and events, expire when idle; the rest is auto-deleted.
    let expires = match kind {
        PacketType::Request => !balanced,
        PacketType::Response | PacketType::Event => true,
        _ => false,
    };
    let mut args = FieldTable::default();
    if let (true, Some(ms)) = (expires, config.expires_ms) {
        args.insert("x-expires".into(), AMQPValue::LongUInt(ms));
    }
    let ttl = match kind {
        PacketType::Event => config.event_ttl_ms,
        PacketType::Heartbeat => config.heartbeat_ttl_ms,
        _ => None,
    };
    if let Some(ms) = ttl {
        args.insert("x-message-ttl".into(), AMQPValue::LongUInt(ms));
    }
    let options = QueueDeclareOptions {
        durable: true,
        // Balanced queues are shared by every node of a queue group and never auto-deleted.
        auto_delete: !expires && !balanced,
        ..Default::default()
    };
    channel
        .queue_declare(queue.into(), options, args)
        .await
        .map_err(amqp_error)?;
    Ok(())
}
