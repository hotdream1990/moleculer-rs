// Ported from moleculerjs/moleculer src/transporters/tcp/udp-broadcaster.js (multicast only)

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use moleculer_rs_core::Cluster;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{net::UdpSocket, sync::watch, time::Instant};

/// Binds the discovery socket and joins the multicast group.
/// The group is joined on the default interface; several nodes can share the port.
pub(crate) fn bind(port: u16, multicast: Ipv4Addr) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    #[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())?;
    socket.join_multicast_v4(&multicast, &Ipv4Addr::UNSPECIFIED)?;
    socket.set_multicast_ttl_v4(1)?;
    socket.set_multicast_loop_v4(true)?;
    UdpSocket::from_std(socket.into())
}

pub(crate) struct Discovery {
    pub socket: UdpSocket,
    pub cluster: Cluster,
    pub group: SocketAddr,
    pub tcp_port: u16,
    pub period: Duration,
}

impl Discovery {
    /// Announces `namespace|nodeID|port` now and then, and records the announcements of others.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let namespace = self.cluster.namespace();
        let message = format!("{namespace}|{}|{}", self.cluster.node_id(), self.tcp_port);
        let mut next = Instant::now() + Duration::from_millis(fastrand::u64(500..1000));
        let mut buf = [0u8; 1024];
        loop {
            tokio::select! {
                received = self.socket.recv_from(&mut buf) => match received {
                    Ok((len, from)) => self.on_message(&buf[..len], from, &namespace),
                    Err(err) => tracing::debug!(%err, "UDP receive failed"),
                },
                _ = tokio::time::sleep_until(next) => {
                    next = Instant::now() + self.period;
                    if let Err(err) = self.socket.send_to(message.as_bytes(), self.group).await {
                        tracing::warn!(%err, "discovery packet broadcast error");
                    }
                }
                _ = shutdown.changed() => break,
            }
        }
    }

    fn on_message(&self, data: &[u8], from: SocketAddr, namespace: &str) {
        let msg = String::from_utf8_lossy(data);
        let parts: Vec<&str> = msg.split('|').collect();
        let [ns, id, port] = parts[..] else { return };
        let Ok(port) = port.parse::<u16>() else {
            return;
        };
        if ns != namespace || id.is_empty() || id == self.cluster.node_id() {
            return;
        }
        let address = from.ip().to_canonical().to_string();
        match self.cluster.node(id) {
            None => self.cluster.add_offline_node(id, &address, port),
            Some(node) if !node.available => self.cluster.update_address(id, &address, port),
            Some(_) => {}
        }
        self.cluster.set_udp_address(id, &address);
    }
}
