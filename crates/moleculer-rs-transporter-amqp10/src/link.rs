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
    link::{DEFAULT_CREDIT, RecvError, delivery::DeliveryInfo, receiver::CreditMode},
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

/// Bound of attaching a sender and of one send, on a broker that does not answer or that gives
/// no credit.
const SEND_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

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
    /// Largest message a receiver delivers; 0 means no limit.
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
            .auto_accept(!ack)
            .attach(&mut *self.session.lock().await)
            .await
            .map_err(amqp_error)?;
        let (stop, mut stopped) = oneshot::channel();
        let cluster = self.cluster.clone();
        let broken = self.broken.clone();
        // Checked here: the library's own limit detaches the link without settling, and the
        // broker then delivers the same message again after every rebuild.
        let max = usize::try_from(self.max_message_size).unwrap_or(usize::MAX);
        let task = tokio::spawn(async move {
            loop {
                let delivery = tokio::select! {
                    _ = &mut stopped => break,
                    d = receiver.recv::<Body<Value>>() => match d {
                        Ok(d) => d,
                        Err(RecvError::MessageDecode(e)) => {
                            tracing::warn!("AMQP 1.0 message for {address} rejected: {e}");
                            // `auto_accept` does not cover a delivery `recv` could not return.
                            reject(&receiver, e.info).await;
                            continue;
                        }
                        Err(e) => {
                            tracing::error!("AMQP 1.0 receiver of {address} stopped: {e}");
                            broken.store(true, Ordering::Release);
                            break;
                        }
                    },
                };
                let data = payload(delivery.body());
                if max > 0 && data.len() > max {
                    tracing::warn!(
                        size = data.len(),
                        max,
                        "AMQP 1.0 message for {address} rejected: larger than max_packet_size"
                    );
                    if ack {
                        reject(&receiver, &delivery).await;
                    }
                    continue;
                }
                incoming(kind, &data);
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
        let sent = tokio::time::timeout(SEND_TIMEOUT, self.send_now(&address, data, ttl_ms)).await;
        sent.unwrap_or_else(|_| Err(amqp_error("publish timed out")))
    }

    async fn send_now(&self, address: &str, data: Vec<u8>, ttl_ms: Option<u32>) -> Result<()> {
        let sender = self.sender(address).await?;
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
            self.senders.lock().await.remove(address);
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

async fn reject(receiver: &Receiver, delivery: impl Into<DeliveryInfo>) {
    if let Err(e) = receiver.reject(delivery, None).await {
        tracing::warn!("AMQP 1.0 reject failed: {e}");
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
