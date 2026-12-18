// Ported from moleculerjs/moleculer src/transporters/tcp/udp-broadcaster.js

use std::{
    io,
    net::{Ipv4Addr, SocketAddr},
    time::Duration,
};

use moleculer_rs_core::Cluster;
use socket2::{Domain, Protocol, Socket, Type};
use tokio::{net::UdpSocket, sync::watch, time::Instant};

use crate::peers::{has_room, valid_endpoint};

/// Binds the discovery socket and joins the multicast group, on the `interface` of this
/// machine (`0.0.0.0` is the default one). Several nodes can share the port.
pub(crate) fn bind(
    port: u16,
    multicast: Option<Ipv4Addr>,
    interface: Ipv4Addr,
    ttl: u32,
) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    #[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.set_broadcast(true)?;
    socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())?;
    if let Some(group) = multicast {
        socket.join_multicast_v4(&group, &interface)?;
        if !interface.is_unspecified() {
            socket.set_multicast_if_v4(&interface)?;
        }
        socket.set_multicast_ttl_v4(ttl)?;
        socket.set_multicast_loop_v4(true)?;
    }
    UdpSocket::from_std(socket.into())
}

pub(crate) struct Discovery {
    pub socket: UdpSocket,
    pub cluster: Cluster,
    /// The multicast group and the broadcast addresses, with the UDP port.
    pub destinations: Vec<SocketAddr>,
    pub tcp_port: u16,
    pub period: Duration,
    /// How many times to announce this node; `0` means no limit.
    pub max_announcements: u32,
    /// Size of the node table at which unknown nodes are no longer added.
    pub max_nodes: usize,
}

impl Discovery {
    /// Announces `namespace|nodeID|port` now and then, and records the announcements of others.
    pub async fn run(self, mut shutdown: watch::Receiver<bool>) {
        let namespace = self.cluster.namespace();
        let message = format!("{namespace}|{}|{}", self.cluster.node_id(), self.tcp_port);
        let mut next = Some(Instant::now() + Duration::from_millis(fastrand::u64(500..1000)));
        let mut announced = 0u32;
        let mut buf = [0u8; 1024];
        loop {
            tokio::select! {
                received = self.socket.recv_from(&mut buf) => match received {
                    Ok((len, from)) => self.on_message(&buf[..len], from, &namespace),
                    Err(err) => tracing::debug!(%err, "UDP receive failed"),
                },
                () = until(next) => {
                    announced = announced.saturating_add(1);
                    let done = self.max_announcements > 0 && announced >= self.max_announcements;
                    next = (!done).then(|| Instant::now() + self.period);
                    for destination in &self.destinations {
                        if let Err(err) = self.socket.send_to(message.as_bytes(), destination).await {
                            tracing::warn!(%destination, %err, "discovery packet broadcast error");
                        }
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
        if !valid_endpoint(&address, port) {
            return;
        }
        // Anyone on the network can send this: it may add a node or move one that is offline,
        // never move one that is connected (the next reconnect would go to the sender).
        let nodes = self.cluster.nodes();
        match nodes.iter().find(|n| &*n.id == id) {
            None if has_room(nodes.len(), self.max_nodes) => {
                self.cluster.add_offline_node(id, &address, port);
            }
            Some(node) if !node.available => self.cluster.update_address(id, &address, port),
            _ => return,
        }
        self.cluster.set_udp_address(id, &address);
    }
}

/// Waits for `at`; forever when there is none.
async fn until(at: Option<Instant>) {
    match at {
        Some(at) => tokio::time::sleep_until(at).await,
        None => std::future::pending().await,
    }
}
