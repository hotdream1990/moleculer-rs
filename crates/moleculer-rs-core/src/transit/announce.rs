// Local node events, as Moleculer emits them: in the order of the changes, without waiting for
// the handlers of one to end before the next.

use std::{
    future::{Future, poll_fn},
    pin::Pin,
    sync::Arc,
    task::Poll,
};

use serde_json::Value;
use tokio::sync::mpsc;

use crate::{ServiceBroker, dispatch::CatchPanic};

pub(super) type Announcement = (&'static str, Value);

impl ServiceBroker {
    /// [`spawn_internal`](Self::spawn_internal) for events whose order matters.
    pub(super) fn announce(&self, event: &'static str, payload: Value) {
        let Some(transit) = self.transit() else {
            return;
        };
        let queue = transit.announcements.get_or_init(|| {
            let (queue, events) = mpsc::unbounded_channel();
            tokio::spawn(emit_in_order(Arc::downgrade(&self.0), events));
            queue
        });
        // The task ends only with the broker.
        let _ = queue.send((event, payload));
    }
}

/// Polls each event once, which starts its handlers up to their first wait, then leaves the rest
/// to its own task.
async fn emit_in_order(
    broker: std::sync::Weak<crate::broker::Inner>,
    mut events: mpsc::UnboundedReceiver<Announcement>,
) {
    while let Some((event, payload)) = events.recv().await {
        let Some(inner) = broker.upgrade() else { break };
        let broker = ServiceBroker(inner);
        let mut emit: Pin<Box<dyn Future<Output = ()> + Send>> =
            Box::pin(async move { broker.emit_internal(event, payload).await });
        let pending = poll_fn(|cx| {
            let polled = Pin::new(&mut CatchPanic(&mut emit)).poll(cx);
            Poll::Ready(polled.is_pending())
        })
        .await;
        if pending {
            tokio::spawn(emit);
        }
    }
}
