//! AMQP 0-9-1 (RabbitMQ) transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `amqp` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/amqp.js

mod queues;

use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};

use futures_util::StreamExt;
use lapin::{
    BasicProperties, Channel, Connection, ConnectionProperties,
    options::{BasicAckOptions, BasicConsumeOptions, BasicPublishOptions, BasicQosOptions},
    types::FieldTable,
};
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Error, Incoming, PacketType, Result, Subscription, Transporter,
};
use queues::{bind_exchange, declare_balanced_queue, declare_queue, targeted};

/// Messages a node handles at once (JS `prefetch`).
const PREFETCH: u16 = 1;

/// AMQP transporter, wire-compatible with the Moleculer JS `AmqpTransporter`.
///
/// Targeted packets go to a queue named like the topic, broadcasts to a fanout exchange
/// with one queue per node. Requests are acknowledged.
pub struct Amqp {
    url: String,
    #[cfg(feature = "tls")]
    ca_file: Option<std::path::PathBuf>,
    state: Arc<Mutex<Option<State>>>,
}

struct State {
    connection: Connection,
    channel: Channel,
    incoming: Incoming,
    /// `(queue, exchange)` pairs to unbind on disconnect.
    bindings: Vec<(String, String)>,
    /// Consumer tags of the `disable_balancer` queues.
    balanced: Vec<String>,
}

impl Amqp {
    /// Creates a transporter for `url`, e.g. `amqp://guest:guest@localhost:5672`.
    /// With the `tls` feature `amqps://` URLs are accepted.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            #[cfg(feature = "tls")]
            ca_file: None,
            state: Arc::default(),
        }
    }

    /// Trusts the PEM certificates in `path` in addition to the native roots (`amqps://` only).
    #[cfg(feature = "tls")]
    #[must_use]
    pub fn tls_ca_file(mut self, path: impl Into<std::path::PathBuf>) -> Self {
        self.ca_file = Some(path.into());
        self
    }

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

async fn open(
    url: String,
    #[cfg(feature = "tls")] ca_file: Option<std::path::PathBuf>,
) -> Result<Connection> {
    let props = ConnectionProperties::default();
    #[cfg(feature = "tls")]
    if let Some(path) = ca_file {
        let pem = std::fs::read_to_string(&path)
            .map_err(|e| Error::server(format!("AMQP: read {}: {e}", path.display())))?;
        let config = lapin::tcp::OwnedTLSConfig {
            cert_chain: Some(pem),
            ..Default::default()
        };
        let runtime = lapin::runtime::default_runtime().map_err(amqp_error)?;
        return Connection::connect_with_config(&url, props, config, runtime)
            .await
            .map_err(amqp_error);
    }
    Connection::connect(&url, props).await.map_err(amqp_error)
}

impl Transporter for Amqp {
    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let url = self.url.clone();
        #[cfg(feature = "tls")]
        let ca_file = self.ca_file.clone();
        Box::pin(async move {
            let connection = open(
                url,
                #[cfg(feature = "tls")]
                ca_file,
            )
            .await?;
            let channel = connection.create_channel().await.map_err(amqp_error)?;
            channel
                .basic_qos(PREFETCH, BasicQosOptions::default())
                .await
                .map_err(amqp_error)?;
            // Own broadcast queues carry the node id: the tail of the REQ topic.
            let node = subscriptions
                .iter()
                .find(|s| s.kind == PacketType::Request)
                .and_then(|s| s.topic.splitn(3, '.').nth(2))
                .unwrap_or_default()
                .to_owned();
            let mut bindings = Vec::new();
            for Subscription { topic, kind } in subscriptions {
                let queue = if targeted(&topic) {
                    topic
                } else {
                    let queue = format!("{topic}.{node}");
                    bind_exchange(&channel, &topic, &queue, kind).await?;
                    bindings.push((queue.clone(), topic));
                    queue
                };
                declare_queue(&channel, &queue, kind).await?;
                let ack = kind == PacketType::Request;
                consume(&channel, &queue, kind, ack, incoming.clone()).await?;
            }
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(State {
                connection,
                channel,
                incoming,
                bindings,
                balanced: Vec::new(),
            });
            Ok(())
        })
    }

    fn balances(&self) -> bool {
        true
    }

    /// One acknowledged consumer per queue, as the JS `subscribeBalancedRequest` /
    /// `subscribeBalancedEvent`. Balanced packets are published straight to these queues.
    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let current = self.state().as_mut().map(|s| {
            let old = std::mem::take(&mut s.balanced);
            (s.channel.clone(), s.incoming.clone(), old)
        });
        Box::pin(async move {
            let Some((channel, incoming, old)) = current else {
                return Ok(());
            };
            for tag in old {
                let _ = channel
                    .basic_cancel(tag.as_str().into(), Default::default())
                    .await;
            }
            let mut tags = Vec::with_capacity(subscriptions.len());
            for BalancedSubscription { topic, kind, .. } in subscriptions {
                declare_balanced_queue(&channel, &topic, kind).await?;
                tags.push(consume(&channel, &topic, kind, true, incoming.clone()).await?);
            }
            if let Some(state) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                state.balanced = tags;
            }
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let channel = self.state().as_ref().map(|s| s.channel.clone());
        Box::pin(async move {
            let channel =
                channel.ok_or_else(|| Error::server("AMQP transporter is not connected"))?;
            let (exchange, key) = if targeted(&topic) {
                ("", topic.as_str())
            } else {
                (topic.as_str(), "")
            };
            channel
                .basic_publish(
                    exchange.into(),
                    key.into(),
                    BasicPublishOptions::default(),
                    &data,
                    BasicProperties::default(),
                )
                .await
                .map_err(amqp_error)?;
            Ok(())
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let state = self.state().take();
        Box::pin(async move {
            if let Some(state) = state {
                // Stop broadcasts reaching a dead node, as the JS transporter does.
                for (queue, exchange) in &state.bindings {
                    let _ = state
                        .channel
                        .queue_unbind(
                            queue.as_str().into(),
                            exchange.as_str().into(),
                            "".into(),
                            FieldTable::default(),
                        )
                        .await;
                }
                let _ = state.channel.close(200, "bye".into()).await;
                let _ = state.connection.close(200, "bye".into()).await;
            }
            Ok(())
        })
    }
}

/// Consumes `queue`, handing every message to `incoming`; returns the consumer tag.
async fn consume(
    channel: &Channel,
    queue: &str,
    kind: PacketType,
    ack: bool,
    incoming: Incoming,
) -> Result<String> {
    let options = BasicConsumeOptions {
        no_ack: !ack,
        ..Default::default()
    };
    let mut consumer = channel
        .basic_consume(queue.into(), "".into(), options, FieldTable::default())
        .await
        .map_err(amqp_error)?;
    let tag = consumer.tag().to_string();
    tokio::spawn(async move {
        while let Some(Ok(delivery)) = consumer.next().await {
            incoming(kind, &delivery.data);
            if ack {
                let _ = delivery.ack(BasicAckOptions::default()).await;
            }
        }
    });
    Ok(tag)
}

fn amqp_error(err: impl fmt::Display) -> Error {
    Error::server(format!("AMQP: {err}"))
}
