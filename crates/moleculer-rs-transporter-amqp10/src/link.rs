//! Receiver tasks, cached senders and message bodies.

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
};

use fe2o3_amqp::{
    Receiver, Sender,
    link::{DEFAULT_CREDIT, RecvError, receiver::CreditMode},
    session::SessionHandle,
    types::{
        messaging::{Body, Header, Message},
        primitives::{Binary, Value},
    },
};
use moleculer_rs_core::{Cluster, Error, Incoming, PacketType, Result};
use tokio::{
    sync::{Mutex, oneshot},
    task::JoinHandle,
};

/// Sender links kept open; beyond this an arbitrary one is closed, since peers pick addresses.
const MAX_SENDERS: usize = 2048;

/// The AMQP session all links share.
pub(crate) type Session = Arc<Mutex<SessionHandle<()>>>;

pub(crate) fn amqp_error(err: impl fmt::Display) -> Error {
    Error::server(format!("AMQP 1.0: {err}"))
}

/// A running receiver: stop it to detach the link.
pub(crate) struct Consumer {
    stop: oneshot::Sender<()>,
    task: JoinHandle<()>,
}

impl Consumer {
    pub(crate) async fn stop(self) {
        let _ = self.stop.send(());
        let _ = self.task.await;
    }
}

/// Opens links with unique names.
pub(crate) struct Links {
    pub(crate) session: Session,
    id: String,
    /// Told about settle failures.
    cluster: Option<Cluster>,
    /// Set when a receiver ended on its own, e.g. the broker detached it or ended the session.
    pub(crate) broken: Arc<AtomicBool>,
    /// Largest message a receiver accepts; 0 means no limit.
    max_message_size: u64,
    count: AtomicU64,
    senders: Mutex<HashMap<String, Arc<Mutex<Sender>>>>,
}

impl Links {
    pub(crate) fn new(
        session: Session,
        id: String,
        cluster: Option<Cluster>,
        max_message_size: u64,
    ) -> Self {
        Self {
            session,
            id,
            cluster,
            broken: Arc::default(),
            max_message_size,
            count: AtomicU64::new(0),
            senders: Mutex::default(),
        }
    }

    fn name(&self, role: &str) -> String {
        format!(
            "{}-{role}-{}",
            self.id,
            self.count.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// Receives from `address`. A requests receiver (`ack`) settles a message only after
    /// `incoming` returned; `credit` messages are in flight at most (0: library default).
    pub(crate) async fn consume(
        &self,
        address: String,
        kind: PacketType,
        ack: bool,
        credit: u32,
        incoming: Incoming,
    ) -> Result<Consumer> {
        let mode = CreditMode::Auto(if credit == 0 { DEFAULT_CREDIT } else { credit });
        let mut receiver = Receiver::builder()
            .name(self.name("r"))
            .source(address.clone())
            .credit_mode(mode)
            .max_message_size(self.max_message_size)
            .auto_accept(!ack)
            .attach(&mut *self.session.lock().await)
            .await
            .map_err(amqp_error)?;
        let (stop, mut stopped) = oneshot::channel();
        let cluster = self.cluster.clone();
        let broken = self.broken.clone();
        let task = tokio::spawn(async move {
            loop {
                let delivery = tokio::select! {
                    _ = &mut stopped => break,
                    d = receiver.recv::<Body<Value>>() => match d {
                        Ok(d) => d,
                        Err(RecvError::MessageSizeExceeded(e)) => {
                            // The library detaches the link; the watcher rebuilds it.
                            tracing::warn!("AMQP 1.0 message for {address} dropped: {e}");
                            broken.store(true, Ordering::Release);
                            break;
                        }
                        Err(e) => {
                            tracing::error!("AMQP 1.0 receiver of {address} stopped: {e}");
                            broken.store(true, Ordering::Release);
                            break;
                        }
                    },
                };
                incoming(kind, &payload(delivery.body()));
                if ack && let Err(e) = receiver.accept(&delivery).await {
                    tracing::warn!("AMQP 1.0 accept failed: {e}");
                    if let Some(cluster) = &cluster {
                        cluster.transporter_error_of("requestAck", &e);
                    }
                }
            }
            let _ = receiver.close().await;
        });
        Ok(Consumer { stop, task })
    }

    /// Sends `data` to `address` over a sender kept per address.
    pub(crate) async fn send(
        &self,
        address: String,
        data: Vec<u8>,
        ttl_ms: Option<u32>,
    ) -> Result<()> {
        let sender = self.sender(&address).await?;
        let header = Header {
            ttl: ttl_ms,
            ..Default::default()
        };
        let message = Message::builder()
            .header(header)
            .value(Value::Binary(Binary::from(data)))
            .build();
        let result = sender.lock().await.send(message).await;
        if let Err(e) = result {
            self.senders.lock().await.remove(&address);
            return Err(amqp_error(e));
        }
        Ok(())
    }

    async fn sender(&self, address: &str) -> Result<Arc<Mutex<Sender>>> {
        if let Some(sender) = self.senders.lock().await.get(address) {
            return Ok(sender.clone());
        }
        let sender = Sender::builder()
            .name(self.name("s"))
            .target(address.to_owned())
            .attach(&mut *self.session.lock().await)
            .await
            .map_err(amqp_error)?;
        let sender = Arc::new(Mutex::new(sender));
        let mut senders = self.senders.lock().await;
        if senders.len() >= MAX_SENDERS
            && let Some(old) = senders.keys().next().cloned()
        {
            // Dropping a sender detaches its link.
            senders.remove(&old);
        }
        senders.insert(address.to_owned(), sender.clone());
        Ok(sender)
    }

    pub(crate) async fn close_senders(&self) {
        let senders: Vec<_> = self.senders.lock().await.drain().map(|(_, s)| s).collect();
        for sender in senders {
            if let Some(sender) = Arc::into_inner(sender) {
                let _ = sender.into_inner().close().await;
            }
        }
    }
}

/// The packet bytes of a message: a binary value (rhea) or data sections.
fn payload(body: &Body<Value>) -> Vec<u8> {
    match body {
        Body::Value(v) => match &v.0 {
            Value::Binary(b) => b.to_vec(),
            Value::String(s) => s.as_bytes().to_vec(),
            _ => Vec::new(),
        },
        Body::Data(batch) => batch.iter().flat_map(|d| d.0.iter().copied()).collect(),
        _ => Vec::new(),
    }
}
