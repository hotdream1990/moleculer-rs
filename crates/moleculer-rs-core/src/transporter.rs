// Ported from moleculerjs/moleculer src/transporters/base.js

use std::sync::Arc;

use crate::{BoxFuture, Cluster, PacketType, Result};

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

/// A topic whose messages go to one member of a queue group, for the broker's
/// `disable_balancer` option: `MOL.REQB.<action>` or `MOL.EVENTB.<group>.<event>`.
#[derive(Debug, Clone)]
pub struct BalancedSubscription {
    /// Topic name, e.g. `MOL.REQB.math.add`.
    pub topic: String,
    /// Queue group: the action name, or the event group.
    pub queue: String,
    /// Packet type of its messages.
    pub kind: PacketType,
}

/// Message bus between nodes, such as NATS.
pub trait Transporter: Send + Sync + 'static {
    /// Whether the transporter can balance requests and events itself (NATS queue groups,
    /// AMQP queues), so the broker's `disable_balancer` option works with it.
    fn balances(&self) -> bool {
        false
    }

    /// Replaces the balanced subscriptions. Called when the local services are published.
    fn subscribe_balanced(
        &self,
        _subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        Box::pin(async { Ok(()) })
    }

    /// Whether the transporter discovers nodes itself, like TCP gossip.
    /// If so, the broker sends no `DISCOVER`/`INFO` and runs no heartbeat timers.
    fn discovery(&self) -> bool {
        false
    }

    /// Hands over the node table. Called before [`connect`](Self::connect).
    fn attach(&self, _cluster: Cluster) {}

    /// Connects and subscribes. Every received message goes to `incoming`.
    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>>;

    /// Publishes a serialized packet. Nothing may leave before the returned future is polled:
    /// a caller registers the answer to a request first and awaits the send after, so a reply
    /// that comes back at once must find it.
    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>>;

    /// Flushes pending messages and disconnects.
    fn disconnect(&self) -> BoxFuture<Result<()>>;
}
