//! Exchanges and queues, declared like the JS transporter does.

use lapin::{
    Channel, ExchangeKind,
    options::{ExchangeDeclareOptions, QueueBindOptions, QueueDeclareOptions},
    types::{AMQPValue, FieldTable},
};
use moleculer_rs_core::{PacketType, Result};

use super::amqp_error;

/// Idle queues expire after this long (JS `autoDeleteQueues`), in milliseconds.
const QUEUE_EXPIRES_MS: u32 = 2 * 60 * 1000;

/// Topics are `PREFIX.CMD` (broadcast) or `PREFIX.CMD.nodeID` (targeted).
pub(crate) fn targeted(topic: &str) -> bool {
    topic.splitn(3, '.').count() == 3
}

pub(crate) async fn bind_exchange(
    channel: &Channel,
    exchange: &str,
    queue: &str,
    kind: PacketType,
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
    declare_queue(channel, queue, kind).await?;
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
pub(crate) async fn declare_queue(channel: &Channel, queue: &str, kind: PacketType) -> Result<()> {
    let expires = matches!(
        kind,
        PacketType::Request | PacketType::Response | PacketType::Event
    );
    let mut args = FieldTable::default();
    if expires {
        args.insert("x-expires".into(), AMQPValue::LongUInt(QUEUE_EXPIRES_MS));
    }
    let options = QueueDeclareOptions {
        durable: true,
        auto_delete: !expires,
        ..Default::default()
    };
    channel
        .queue_declare(queue.into(), options, args)
        .await
        .map_err(amqp_error)?;
    Ok(())
}
