//! NATS transporter for [moleculer-rs](https://github.com/hotdream1990/moleculer-rs).
//!
//! Enable it with the `nats` feature of the `moleculer-rs` crate.

// Ported from moleculerjs/moleculer src/transporters/nats.js

use std::{
    fmt,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
};

use futures_util::StreamExt;
use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter,
};
use tokio::task::JoinHandle;

/// NATS transporter, wire-compatible with the Moleculer JS `NatsTransporter`.
pub struct Nats {
    url: String,
    state: Arc<Mutex<Option<State>>>,
    cluster: Arc<Mutex<Option<Cluster>>>,
    /// Set on our own `disconnect`, so the client closing is not a lost connection.
    closing: Arc<AtomicBool>,
}

struct State {
    client: async_nats::Client,
    incoming: Incoming,
    readers: Vec<JoinHandle<()>>,
    /// Readers of the queue-group subscriptions of `disable_balancer`.
    balanced: Vec<JoinHandle<()>>,
}

impl Nats {
    /// Creates a transporter for `url`, e.g. `nats://localhost:4222`.
    /// Separate several servers with commas.
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            state: Arc::default(),
            cluster: Arc::default(),
            closing: Arc::default(),
        }
    }

    fn state(&self) -> MutexGuard<'_, Option<State>> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl Transporter for Nats {
    fn attach(&self, cluster: Cluster) {
        *self.cluster.lock().unwrap_or_else(|e| e.into_inner()) = Some(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let (url, slot) = (self.url.clone(), self.state.clone());
        let (cluster, closing) = (self.cluster.clone(), self.closing.clone());
        self.closing.store(false, Ordering::Release);
        Box::pin(async move {
            // The client reconnects and resubscribes by itself; only report it to the broker.
            let down = Arc::new(AtomicBool::new(false));
            let options = async_nats::ConnectOptions::new().event_callback(move |event| {
                let (cluster, closing, down) = (cluster.clone(), closing.clone(), down.clone());
                async move {
                    if closing.load(Ordering::Acquire) {
                        return;
                    }
                    let cluster = cluster.lock().unwrap_or_else(|e| e.into_inner()).clone();
                    let Some(cluster) = cluster else { return };
                    match event {
                        async_nats::Event::Disconnected => {
                            down.store(true, Ordering::Release);
                            cluster.connection_lost();
                        }
                        async_nats::Event::Connected if down.swap(false, Ordering::AcqRel) => {
                            cluster.reconnected();
                        }
                        _ => {}
                    }
                }
            });
            let client = options.connect(url.as_str()).await.map_err(nats_error)?;
            let mut readers = Vec::with_capacity(subscriptions.len());
            for Subscription { topic, kind } in subscriptions {
                let subscriber = client.subscribe(topic).await.map_err(nats_error)?;
                readers.push(read(subscriber, kind, incoming.clone()));
            }
            // Subscriptions must reach the server before the first DISCOVER goes out.
            client.flush().await.map_err(nats_error)?;
            let state = State {
                client,
                incoming,
                readers,
                balanced: Vec::new(),
            };
            *slot.lock().unwrap_or_else(|e| e.into_inner()) = Some(state);
            Ok(())
        })
    }

    fn balances(&self) -> bool {
        true
    }

    /// Queue subscriptions, as the JS `subscribeBalancedRequest` / `subscribeBalancedEvent`.
    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        let slot = self.state.clone();
        let current = self.state().as_mut().map(|s| {
            for reader in s.balanced.drain(..) {
                reader.abort();
            }
            (s.client.clone(), s.incoming.clone())
        });
        Box::pin(async move {
            let Some((client, incoming)) = current else {
                return Ok(());
            };
            let mut readers = Vec::with_capacity(subscriptions.len());
            for BalancedSubscription { topic, queue, kind } in subscriptions {
                // Moleculer's `**` wildcard is `>` in NATS.
                let topic = match topic.find("**") {
                    Some(at) => format!("{}>", &topic[..at]),
                    None => topic,
                };
                let subscriber = client
                    .queue_subscribe(topic, queue)
                    .await
                    .map_err(nats_error)?;
                readers.push(read(subscriber, kind, incoming.clone()));
            }
            client.flush().await.map_err(nats_error)?;
            if let Some(state) = slot.lock().unwrap_or_else(|e| e.into_inner()).as_mut() {
                state.balanced = readers;
            }
            Ok(())
        })
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        let client = self.state().as_ref().map(|s| s.client.clone());
        Box::pin(async move {
            let client =
                client.ok_or_else(|| Error::server("NATS transporter is not connected"))?;
            client.publish(topic, data.into()).await.map_err(nats_error)
        })
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        self.closing.store(true, Ordering::Release);
        let state = self.state().take();
        Box::pin(async move {
            let Some(state) = state else { return Ok(()) };
            state.client.flush().await.map_err(nats_error)?;
            for reader in state.readers.into_iter().chain(state.balanced) {
                reader.abort();
            }
            Ok(())
        })
    }
}

/// Hands every message of `subscriber` to `incoming`.
fn read(
    mut subscriber: async_nats::Subscriber,
    kind: moleculer_rs_core::PacketType,
    incoming: Incoming,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        while let Some(msg) = subscriber.next().await {
            incoming(kind, &msg.payload);
        }
    })
}

fn nats_error(err: impl fmt::Display) -> Error {
    Error::server(format!("NATS: {err}"))
}
