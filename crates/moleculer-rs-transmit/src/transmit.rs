// Ported from moleculerjs/moleculer src/middlewares/transmit (shared wrapper for compression.js and encryption.js)

use std::sync::Arc;

use moleculer_rs_core::{
    BalancedSubscription, BoxFuture, Cluster, Error, Incoming, Result, Subscription, Transporter,
};

use crate::CodecError;

/// Reversible byte transform applied to every packet.
pub trait Codec: Send + Sync + 'static {
    /// Transforms an outgoing packet.
    fn encode(&self, data: Vec<u8>) -> std::result::Result<Vec<u8>, CodecError>;
    /// Restores an incoming packet.
    fn decode(&self, data: &[u8]) -> std::result::Result<Vec<u8>, CodecError>;
}

/// Transporter wrapper that runs every packet through a [`Codec`].
pub struct Transmit<T, C> {
    pub(crate) inner: T,
    pub(crate) codec: Arc<C>,
}

impl<T: std::fmt::Debug, C> std::fmt::Debug for Transmit<T, C> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Transmit")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<T, C> Transmit<T, C> {
    /// Wraps a transporter so that every packet goes through `codec`, e.g. a [`Codec`] of
    /// your own.
    pub fn wrap(inner: T, codec: C) -> Self {
        Self {
            inner,
            codec: Arc::new(codec),
        }
    }
}

impl<T: Transporter, C: Codec> Transporter for Transmit<T, C> {
    fn balances(&self) -> bool {
        self.inner.balances()
    }

    fn subscribe_balanced(
        &self,
        subscriptions: Vec<BalancedSubscription>,
    ) -> BoxFuture<Result<()>> {
        self.inner.subscribe_balanced(subscriptions)
    }

    fn discovery(&self) -> bool {
        self.inner.discovery()
    }

    fn attach(&self, cluster: Cluster) {
        self.inner.attach(cluster);
    }

    fn connect(
        &self,
        subscriptions: Vec<Subscription>,
        incoming: Incoming,
    ) -> BoxFuture<Result<()>> {
        let codec = self.codec.clone();
        let wrapped: Incoming = Arc::new(move |kind, data| match codec.decode(data) {
            Ok(plain) => incoming(kind, &plain),
            Err(err) => tracing::warn!("dropping {kind:?} packet, decode failed: {err}"),
        });
        self.inner.connect(subscriptions, wrapped)
    }

    fn publish(&self, topic: String, data: Vec<u8>) -> BoxFuture<Result<()>> {
        match self.codec.encode(data) {
            Ok(data) => self.inner.publish(topic, data),
            Err(err) => Box::pin(std::future::ready(Err(Error::new(
                format!("packet encode failed: {err}"),
                500,
                "TRANSMIT_ENCODE_ERROR",
            )))),
        }
    }

    fn disconnect(&self) -> BoxFuture<Result<()>> {
        self.inner.disconnect()
    }
}
