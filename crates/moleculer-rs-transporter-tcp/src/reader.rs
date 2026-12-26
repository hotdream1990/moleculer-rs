// Ported from moleculerjs/moleculer src/transporters/tcp/tcp-reader.js

use std::{io, sync::Arc, time::Duration};

use moleculer_rs_core::{Cluster, Incoming};
use tokio::{
    io::BufReader,
    net::{TcpListener, TcpStream},
    sync::{OwnedSemaphorePermit, Semaphore, watch},
    time::Instant,
};

use crate::{
    frame::{self, Kind},
    gossip::Gossip,
    socket,
};

pub(crate) struct Reader {
    pub cluster: Cluster,
    pub gossip: Gossip,
    pub incoming: Incoming,
    pub max_packet_size: usize,
    /// Time a packet gets to arrive once it has started; `ZERO` for no limit.
    pub read_timeout: Duration,
    /// Most connections at a time; `0` for no limit.
    pub max_connections: usize,
}

/// A refusal is logged at most this often.
const REFUSAL_LOG_INTERVAL: Duration = Duration::from_secs(10);

impl Reader {
    /// Accepts connections until shutdown.
    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let slots =
            (self.max_connections > 0).then(|| Arc::new(Semaphore::new(self.max_connections)));
        let (mut refused, mut logged) = (0u64, None::<Instant>);
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((stream, peer)) => {
                        let permit = match &slots {
                            Some(slots) => match slots.clone().try_acquire_owned() {
                                Ok(permit) => Some(permit),
                                Err(_) => {
                                    refused += 1;
                                    if logged.is_none_or(|at| at.elapsed() >= REFUSAL_LOG_INTERVAL) {
                                        tracing::warn!(
                                            %peer, refused, limit = self.max_connections,
                                            "too many incoming TCP connections, closing"
                                        );
                                        (refused, logged) = (0, Some(Instant::now()));
                                    }
                                    continue;
                                }
                            },
                            None => None,
                        };
                        tokio::spawn(self.clone().handle(stream, shutdown.clone(), permit));
                    }
                    Err(err) => {
                        // Out of file descriptors, say: do not spin on the same error.
                        tracing::warn!(%err, "TCP accept failed");
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                },
                _ = shutdown.changed() => break,
            }
        }
    }

    async fn handle(
        self: Arc<Self>,
        stream: TcpStream,
        mut shutdown: watch::Receiver<bool>,
        _permit: Option<OwnedSemaphorePermit>,
    ) {
        socket::tune(&stream);
        let remote = stream
            .peer_addr()
            .map(|addr| addr.ip().to_canonical().to_string())
            .unwrap_or_default();
        let mut reader = BufReader::new(stream);
        // A peer says hello as soon as it connects: one that stays silent holds a slot for
        // nothing. After that a connection may idle for as long as it likes.
        let mut first = !self.read_timeout.is_zero();
        loop {
            let frame = frame::read(&mut reader, self.max_packet_size, self.read_timeout);
            let read = tokio::select! {
                read = within(first.then_some(self.read_timeout), frame) => read,
                _ = shutdown.changed() => return,
            };
            first = false;
            match read {
                Ok(Some((kind, data))) => self.dispatch(kind, &data, &remote),
                Ok(None) => return,
                Err(err) => return self.dropped(&remote, &err),
            }
        }
    }

    /// Why a connection is closed. The peer only sees it close, so a packet that this node
    /// refuses has to show here.
    fn dropped(&self, remote: &str, err: &io::Error) {
        match err.kind() {
            io::ErrorKind::FileTooLarge => {
                tracing::warn!(%remote, %err, "TCP client dropped, see max_packet_size");
                let err = format!("TCP: {err}, from {remote}");
                self.cluster.transporter_error_of("messageTooLarge", &err);
            }
            io::ErrorKind::InvalidData => tracing::warn!(%remote, %err, "TCP client dropped"),
            _ => tracing::debug!(%remote, %err, "TCP client dropped"),
        }
    }

    fn dispatch(&self, kind: Kind, data: &[u8], remote: &str) {
        match kind {
            Kind::Packet(packet) => (self.incoming)(packet, data),
            Kind::GossipHello => self.gossip.process_hello(data, remote),
            Kind::GossipReq => self.gossip.process_request(data),
            Kind::GossipRes => self.gossip.process_response(data),
        }
    }
}

/// `future`, but a timeout error when it takes longer than `limit`.
async fn within<T>(
    limit: Option<Duration>,
    future: impl Future<Output = io::Result<T>>,
) -> io::Result<T> {
    match limit {
        Some(limit) => tokio::time::timeout(limit, future)
            .await
            .unwrap_or_else(|_| Err(io::ErrorKind::TimedOut.into())),
        None => future.await,
    }
}
