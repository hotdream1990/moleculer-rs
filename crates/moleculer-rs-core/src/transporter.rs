// Ported from moleculerjs/moleculer src/transporters/base.js

use std::sync::Arc;

use crate::{BoxFuture, PacketType, Result};

/// Receives raw packets. The packet type comes from the subscribed topic.
pub type Incoming = Arc<dyn Fn(PacketType, &[u8]) + Send + Sync>;

/// A topic to subscribe to and the packet type it carries.
#[derive(Debug, Clone)]
pub struct Subscription {
    /// Topic name, e.g. `MOL.REQ.node-1`.
    pub topic: String,
    /// Packet type of its messages.
    pub kind: PacketType,
}

/// Message bus between nodes, such as NATS.
pub trait Transporter: Send + Sync + 'static {
    /// Connects and subscribes. Every received message goes to `incoming`.
    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>>;

    /// Publishes a serialized packet.
    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>>;

    /// Flushes pending messages and disconnects.
    fn disconnect(&self) -> BoxFuture<Result<()>>;
}
