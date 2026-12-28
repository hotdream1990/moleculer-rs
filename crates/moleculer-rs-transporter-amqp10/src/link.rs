//! Receiver tasks, cached senders and message bodies.

use std::{
    collections::HashMap,
    fmt,
    sync::{
        Arc, Mutex as StdMutex, PoisonError,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use fe2o3_amqp::{
    Receiver, Sender,
    link::{
        DEFAULT_CREDIT, IllegalLinkStateError, RecvError, delivery::DeliveryInfo,
        receiver::CreditMode,
    },
    session::SessionHandle,
    types::{
        messaging::{Body, Header, Message},
        primitives::{Binary, Value},
    },
};
use moleculer_rs_core::{Cluster, Error, Incoming, PacketType, Result, receive_tracked};
use tokio::{
    sync::{Mutex, oneshot},
    task::JoinSet,
};

mod replies;

/// Bound of attaching a sender and of one send, on a broker that does not answer or that gives
/// no credit.
const SEND_TIMEOUT: Duration = Duration::from_secs(30);

/// Sender links kept open; beyond this an arbitrary one is closed, since peers pick addresses.
const MAX_SENDERS: usize = 2048;

/// The AMQP session all links share.
pub(crate) type Session = Arc<Mutex<SessionHandle<()>>>;

pub(crate) fn amqp_error(err: impl fmt::Display) -> Error {
    Error::server(format!("AMQP 1.0: {err}"))
}

/// A running receiver. Dropping it stops the receiver: it takes no more messages, and detaches
/// once those it took are settled.
pub(crate) struct Consumer {
    _stop: oneshot::Sender<()>,
}

/// Opens links with unique names.
pub(crate) struct Links {
    pub(crate) session: Session,
    id: String,
    /// Told about settle failures, and asked when to start.
    cluster: Option<Cluster>,
    /// Set when a receiver ended on its own, e.g. the broker detached it or ended the session.
    pub(crate) broken: Arc<AtomicBool>,
    /// Largest message a receiver delivers; 0 means no limit.
    max_message_size: u64,
    count: AtomicU64,
    senders: Mutex<HashMap<String, Arc<Mutex<Sender>>>>,
    /// The tasks of the receivers, stopped ones included until they are detached.
    receivers: StdMutex<JoinSet<()>>,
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
            receivers: StdMutex::default(),
        }
    }

    fn name(&self, role: &str) -> String {
        format!(
            "{}-{role}-{}",
            self.id,
            self.count.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// Receives from `address`. With `ack` a message is settled once it is handled, and `limit`
    /// of them are handled at once at most (0: no limit); without, as soon as it is received.
    pub(crate) async fn consume(
        &self,
        address: String,
        kind: PacketType,
        ack: bool,
        limit: u32,
        incoming: Incoming,
    ) -> Result<Consumer> {
        let mut receiver = Receiver::builder()
            .name(self.name("r"))
            .source(address.clone())
            .credit_mode(if ack {
                // The automatic one counts settled messages, not the ones being handled.
                CreditMode::Manual
            } else {
                CreditMode::Auto(DEFAULT_CREDIT)
            })
            .auto_accept(!ack)
            .attach(&mut *self.session.lock().await)
            .await
            .map_err(amqp_error)?;
        if ack {
            grant(&mut receiver, limit, 0).await.map_err(amqp_error)?;
        }
        let (stop, mut stopped) = oneshot::channel::<()>();
        let cluster = self.cluster.clone();
        let broken = self.broken.clone();
        // Checked here: the library's own limit detaches the link without settling, and the
        // broker then delivers the same message again after every rebuild.
        let max = usize::try_from(self.max_message_size).unwrap_or(usize::MAX);
        let task = async move {
            // The messages being handled.
            let mut running = JoinSet::<DeliveryInfo>::new();
            let mut stopping = false;
            if let (true, Some(cluster)) = (ack, &cluster) {
                // The queue may hold requests already.
                cluster.until_connected().await;
            }
            let accepted = |result: std::result::Result<(), _>| {
                if let Err(e) = result {
                    tracing::warn!("AMQP 1.0 accept failed: {e}");
                    if let Some(cluster) = &cluster {
                        cluster.transporter_error_of("requestAck", &e);
                    }
                }
            };
            while !stopping || !running.is_empty() {
                let delivery = tokio::select! {
                    _ = &mut stopped, if !stopping => {
                        stopping = true;
                        if ack {
                            let _ = receiver.set_credit(0).await;
                        }
                        continue;
                    }
                    Some(done) = running.join_next() => {
                        if let Ok(delivery) = done {
                            accepted(receiver.accept(delivery).await);
                        }
                        if !stopping {
                            let _ = grant(&mut receiver, limit, running.len()).await;
                        }
                        continue;
                    }
                    d = receiver.recv::<Body<Value>>() => match d {
                        Ok(d) => d,
                        Err(RecvError::MessageDecode(e)) => {
                            tracing::warn!("AMQP 1.0 message for {address} rejected: {e}");
                            // `auto_accept` does not cover a delivery `recv` could not return.
                            reject(&receiver, e.info).await;
                            if ack && !stopping {
                                let _ = grant(&mut receiver, limit, running.len()).await;
                            }
                            continue;
                        }
                        Err(e) => {
                            tracing::error!("AMQP 1.0 receiver of {address} stopped: {e}");
                            broken.store(true, Ordering::Release);
                            break;
                        }
                    },
                };
                if stopping {
                    // Sent before the broker saw that this receiver takes no more.
                    if ack {
                        let _ = receiver.release(&delivery).await;
                    }
                    continue;
                }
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
                } else if !ack {
                    incoming(kind, &data);
                } else if let Some(handled) = receive_tracked(&incoming, kind, &data) {
                    let delivery = DeliveryInfo::from(&delivery);
                    running.spawn(async move {
                        handled.await;
                        delivery
                    });
                } else {
                    accepted(receiver.accept(&delivery).await);
                }
                if ack {
                    let _ = grant(&mut receiver, limit, running.len()).await;
                }
            }
            let _ = receiver.close().await;
        };
        let mut receivers = self.receivers();
        while receivers.try_join_next().is_some() {}
        receivers.spawn(task);
        Ok(Consumer { _stop: stop })
    }

    fn receivers(&self) -> std::sync::MutexGuard<'_, JoinSet<()>> {
        self.receivers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits up to `wait` for the stopped receivers to settle their messages, and leaves the
    /// messages still being handled to the broker.
    pub(crate) async fn close_receivers(&self, wait: Duration) {
        let mut receivers = std::mem::take(&mut *self.receivers());
        let closing = async { while receivers.join_next().await.is_some() {} };
        let _ = tokio::time::timeout(wait, closing).await;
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

/// Lets the broker send as many messages as may be handled besides the `running` ones.
async fn grant(
    receiver: &mut Receiver,
    limit: u32,
    running: usize,
) -> std::result::Result<(), IllegalLinkStateError> {
    let credit = if limit == 0 {
        DEFAULT_CREDIT
    } else {
        limit.saturating_sub(u32::try_from(running).unwrap_or(u32::MAX))
    };
    // Without a limit, topped up by halves to save frames.
    if receiver.credit() == credit || (limit == 0 && receiver.credit() > credit / 2) {
        return Ok(());
    }
    receiver.set_credit(credit).await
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
