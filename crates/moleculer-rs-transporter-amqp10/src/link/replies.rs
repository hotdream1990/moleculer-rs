//! One receiver task for `RES` and `DISCONNECT`: a node answers and then says goodbye, and the
//! goodbye handled first would fail a call that has its answer.

use std::{sync::atomic::Ordering, time::Duration};

use fe2o3_amqp::{
    Receiver,
    link::{DEFAULT_CREDIT, RecvError, delivery::Delivery, receiver::CreditMode},
    types::{messaging::Body, primitives::Value},
};
use moleculer_rs_core::{Incoming, PacketType, Result};
use tokio::{
    sync::oneshot,
    time::{Instant, timeout},
};

use super::{Consumer, Links, amqp_error, payload, reject};

/// A `DISCONNECT` is delivered once no answer has come for this long, and at the latest after
/// [`LAST_ANSWERS_MAX`]: the broker does not keep the order of two queues.
const LAST_ANSWERS_QUIET: Duration = Duration::from_millis(50);
const LAST_ANSWERS_MAX: Duration = Duration::from_millis(500);

type Received = std::result::Result<Delivery<Body<Value>>, RecvError>;

/// What the two receivers share.
struct Deliver {
    incoming: Incoming,
    max: usize,
}

impl Deliver {
    /// Hands one received message on; false when the receiver ended.
    async fn on(
        &self,
        receiver: &Receiver,
        address: &str,
        kind: PacketType,
        received: Received,
    ) -> bool {
        match received {
            Ok(delivery) => {
                let data = payload(delivery.body());
                if self.max > 0 && data.len() > self.max {
                    tracing::warn!(
                        size = data.len(),
                        max = self.max,
                        "AMQP 1.0 message for {address} rejected: larger than max_packet_size"
                    );
                } else {
                    (self.incoming)(kind, &data);
                }
            }
            Err(RecvError::MessageDecode(e)) => {
                tracing::warn!("AMQP 1.0 message for {address} rejected: {e}");
                reject(receiver, e.info).await;
            }
            Err(e) => {
                tracing::error!("AMQP 1.0 receiver of {address} stopped: {e}");
                return false;
            }
        }
        true
    }
}

impl Links {
    async fn attach_settled(&self, address: &str) -> Result<Receiver> {
        Receiver::builder()
            .name(self.name("r"))
            .source(address.to_owned())
            .credit_mode(CreditMode::Auto(DEFAULT_CREDIT))
            .auto_accept(true)
            .attach(&mut *self.session.lock().await)
            .await
            .map_err(amqp_error)
    }

    /// Receives the answers from `responses` and the goodbyes from `disconnects`.
    pub(crate) async fn consume_replies(
        &self,
        responses: String,
        disconnects: String,
        incoming: Incoming,
    ) -> Result<Consumer> {
        let mut answers = self.attach_settled(&responses).await?;
        let mut goodbyes = self.attach_settled(&disconnects).await?;
        let (stop, mut stopped) = oneshot::channel::<()>();
        let broken = self.broken.clone();
        let deliver = Deliver {
            incoming,
            max: usize::try_from(self.max_message_size).unwrap_or(usize::MAX),
        };
        let task = async move {
            let lost = loop {
                tokio::select! {
                    _ = &mut stopped => break false,
                    next = answers.recv::<Body<Value>>() => {
                        let kind = PacketType::Response;
                        if !deliver.on(&answers, &responses, kind, next).await {
                            break true;
                        }
                    }
                    next = goodbyes.recv::<Body<Value>>() => {
                        let until = Instant::now() + LAST_ANSWERS_MAX;
                        loop {
                            let left = until.saturating_duration_since(Instant::now());
                            let wait = left.min(LAST_ANSWERS_QUIET);
                            let Ok(answer) = timeout(wait, answers.recv::<Body<Value>>()).await else {
                                break;
                            };
                            let kind = PacketType::Response;
                            let open = deliver.on(&answers, &responses, kind, answer).await;
                            if !open || left.is_zero() {
                                break;
                            }
                        }
                        let kind = PacketType::Disconnect;
                        if !deliver.on(&goodbyes, &disconnects, kind, next).await {
                            break true;
                        }
                    }
                }
            };
            if lost {
                broken.store(true, Ordering::Release);
            }
            let _ = answers.close().await;
            let _ = goodbyes.close().await;
        };
        let mut receivers = self.receivers();
        while receivers.try_join_next().is_some() {}
        receivers.spawn(task);
        Ok(Consumer { _stop: stop })
    }
}
