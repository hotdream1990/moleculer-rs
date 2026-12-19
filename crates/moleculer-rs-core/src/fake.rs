// Ported from moleculerjs/moleculer src/transporters/fake.js

use std::{
    collections::HashMap,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
};

use crate::{BoxFuture, Incoming, PacketType, Result, Subscription, Transporter};

type Subscribers = Vec<(u64, PacketType, Incoming)>;

/// Topics of the brokers in this process.
fn bus() -> &'static Mutex<HashMap<String, Subscribers>> {
    static BUS: OnceLock<Mutex<HashMap<String, Subscribers>>> = OnceLock::new();
    BUS.get_or_init(Mutex::default)
}

fn lock() -> std::sync::MutexGuard<'static, HashMap<String, Subscribers>> {
    bus().lock().unwrap_or_else(|e| e.into_inner())
}

/// In-process transporter: brokers in the same process talk without a server. For tests and
/// demos; give each group of brokers its own namespace to keep them apart.
pub struct Fake {
    id: u64,
}

impl Default for Fake {
    fn default() -> Self {
        Self::new()
    }
}

impl Fake {
    /// A transporter on the process-wide bus.
    pub fn new() -> Self {
        static NEXT: AtomicU64 = AtomicU64::new(1);
        Self {
            id: NEXT.fetch_add(1, Ordering::Relaxed),
        }
    }
}

impl Transporter for Fake {
    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let mut bus = lock();
        for sub in subscriptions {
            let subscribers = bus.entry(sub.topic).or_default();
            subscribers.push((self.id, sub.kind, incoming.clone()));
        }
        Box::pin(async { Ok(()) })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        // Delivered when the future is polled, as the other transporters send, so a caller
        // that registers the answer before it awaits the send is ready for a reply that comes
        // back at once.
        Box::pin(async move {
            // Copied out so handlers may publish without holding the bus.
            let subscribers = lock().get(&topic).cloned().unwrap_or_default();
            for (_, kind, incoming) in subscribers {
                incoming(kind, &data);
            }
            Ok(())
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        let mut bus = lock();
        for subscribers in bus.values_mut() {
            subscribers.retain(|(id, _, _)| *id != self.id);
        }
        bus.retain(|_, subscribers| !subscribers.is_empty());
        Box::pin(async { Ok(()) })
    }
}
