// Ported from moleculerjs/moleculer src/transporters/base.js

use std::{cell::Cell, sync::Arc};

use tokio::sync::oneshot;

use crate::{BoxFuture, Cluster, PacketType, Result};

/// Receives raw packets. The packet type comes from the subscribed topic.
pub type Incoming = Arc<dyn Fn(PacketType, &[u8]) + Send + Sync>;

thread_local! {
    /// Whether the packet being received comes from [`receive_tracked`].
    static WANTED: Cell<bool> = const { Cell::new(false) };
    /// What is left of that packet.
    static LEFT: Cell<Option<BoxFuture<()>>> = const { Cell::new(None) };
}

/// Gives a packet to `incoming` and returns what is left to do, for a transporter whose
/// messages are acknowledged once they are handled, so that the message broker delivers them
/// again when this node dies meanwhile.
///
/// The future ends when the answer of a request is sent, or when every handler of an event is
/// done, whether they succeeded or not. `None` means that nothing is left: acknowledge now. This
/// is also so for a request with a stream, since its handler waits for messages that come after
/// this one.
///
/// It works through transporters that wrap another one (compression, encryption, logging), as
/// long as they call their own `incoming` before they return.
#[must_use = "acknowledge the message when the future ends"]
pub fn receive_tracked(
    incoming: &Incoming,
    kind: PacketType,
    data: &[u8],
) -> Option<BoxFuture<()>> {
    // `incoming` is synchronous, so the core finds the mark on this thread and leaves its future
    // there. The outer values are put back for a handler that ends up here again.
    let outer = (WANTED.replace(true), LEFT.take());
    incoming(kind, data);
    WANTED.set(outer.0);
    LEFT.replace(outer.1)
}

/// Whether to track the packet being received. Asked once per packet: one received while the
/// handler of this one starts is not tracked by it.
pub(crate) fn take_wanted() -> bool {
    WANTED.replace(false)
}

/// Leaves a future for [`receive_tracked`] that ends when the returned sender is dropped.
pub(crate) fn track() -> oneshot::Sender<()> {
    let (done, handled) = oneshot::channel();
    LEFT.set(Some(Box::pin(async move {
        let _ = handled.await;
    })));
    done
}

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
    /// The name of the type, for `$node.options`. One that wraps another at run time gives the
    /// name of that one.
    fn type_name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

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

    /// Connects and subscribes. Every received message goes to `incoming`, or to
    /// [`receive_tracked`] with it if the message is acknowledged once it is handled.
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
