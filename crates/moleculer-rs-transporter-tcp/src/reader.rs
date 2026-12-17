// Ported from moleculerjs/moleculer src/transporters/tcp/tcp-reader.js

use std::sync::Arc;

use moleculer_rs_core::Incoming;
use tokio::{
    io::BufReader,
    net::{TcpListener, TcpStream},
    sync::watch,
};

use crate::{
    frame::{self, Kind},
    gossip::Gossip,
    socket,
};

pub(crate) struct Reader {
    pub gossip: Gossip,
    pub incoming: Incoming,
    pub max_packet_size: usize,
}

impl Reader {
    /// Accepts connections until shutdown.
    pub async fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        mut shutdown: watch::Receiver<bool>,
    ) {
        loop {
            tokio::select! {
                accepted = listener.accept() => match accepted {
                    Ok((stream, _)) => {
                        tokio::spawn(self.clone().handle(stream, shutdown.clone()));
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

    async fn handle(self: Arc<Self>, stream: TcpStream, mut shutdown: watch::Receiver<bool>) {
        socket::tune(&stream);
        let remote = stream
            .peer_addr()
            .map(|addr| addr.ip().to_canonical().to_string())
            .unwrap_or_default();
        let mut reader = BufReader::new(stream);
        loop {
            let read = tokio::select! {
                read = frame::read(&mut reader, self.max_packet_size) => read,
                _ = shutdown.changed() => return,
            };
            match read {
                Ok(Some((kind, data))) => self.dispatch(kind, &data, &remote),
                Ok(None) => return,
                Err(err) => return tracing::debug!(%remote, %err, "TCP client dropped"),
            }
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
