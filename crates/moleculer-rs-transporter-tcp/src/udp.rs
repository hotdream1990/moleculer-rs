// Ported from moleculerjs/moleculer src/transporters/tcp/udp-broadcaster.js

use std::{
    io,
    net::{IpAddr, Ipv4Addr, SocketAddr},
    time::Duration,
};

use moleculer_rs_core::Cluster;
use socket2::{Domain, Protocol, SockRef, Socket, Type};
use tokio::{net::UdpSocket, sync::watch, time::Instant};

use crate::peers::{has_room, valid_endpoint};

/// Binds the discovery socket. Several nodes can share the port.
pub(crate) fn bind(port: u16) -> io::Result<UdpSocket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_reuse_address(true)?;
    #[cfg(all(unix, not(any(target_os = "solaris", target_os = "illumos"))))]
    socket.set_reuse_port(true)?;
    socket.set_nonblocking(true)?;
    socket.set_broadcast(true)?;
    socket.bind(&SocketAddr::from((Ipv4Addr::UNSPECIFIED, port)).into())?;
    UdpSocket::from_std(socket.into())
}

/// The IPv4 addresses of this machine to use for multicast, as Moleculer does: all of them,
/// without loopback. `0.0.0.0` (the default interface) when none is found.
pub(crate) fn interfaces() -> Vec<Ipv4Addr> {
    let found = if_addrs::get_if_addrs()
        .inspect_err(|err| tracing::warn!(%err, "unable to list the network interfaces"))
        .unwrap_or_default();
    let mut list: Vec<Ipv4Addr> = found
        .iter()
        .filter(|interface| !interface.is_loopback())
        .filter_map(|interface| match interface.ip() {
            IpAddr::V4(ip) => Some(ip),
            IpAddr::V6(_) => None,
        })
        .collect();
    if list.is_empty() {
        list.push(Ipv4Addr::UNSPECIFIED);
    }
    list
}

/// Joins `group` on each of the `interfaces` and returns those where that worked, the default
/// interface of the group last.
pub(crate) fn join(
    socket: &UdpSocket,
    group: Ipv4Addr,
    interfaces: Vec<Ipv4Addr>,
    ttl: u32,
) -> Vec<Ipv4Addr> {
    let options = SockRef::from(socket);
    if let Err(err) = options
        .set_multicast_ttl_v4(ttl)
        .and_then(|()| options.set_multicast_loop_v4(true))
    {
        tracing::warn!(%err, "unable to set the multicast options");
    }
    let mut joined: Vec<Ipv4Addr> = interfaces
        .into_iter()
        .filter(|interface| {
            let joined = socket.join_multicast_v4(group, *interface);
            if let Err(err) = &joined {
                tracing::debug!(%interface, %err, "unable to join the multicast group");
            }
            joined.is_ok()
        })
        .collect();
    if joined.is_empty() {
        tracing::warn!(%group, "unable to join the multicast group, not using multicast");
    }
    let default = default_interface(group);
    joined.sort_by_key(|interface| Some(*interface) == default);
    joined
}

/// The address the system sends to `group` from when no interface is chosen.
fn default_interface(group: Ipv4Addr) -> Option<Ipv4Addr> {
    let socket = std::net::UdpSocket::bind((Ipv4Addr::UNSPECIFIED, 0)).ok()?;
    socket.connect((group, 9)).ok()?;
    match socket.local_addr().ok()?.ip() {
        IpAddr::V4(ip) => Some(ip),
        IpAddr::V6(_) => None,
    }
}

pub(crate) struct Discovery {
    pub socket: UdpSocket,
    pub cluster: Cluster,
    /// The multicast group, with the UDP port; `None` when not used.
    pub multicast: Option<SocketAddr>,
    /// The interfaces the group is sent on, the default one last.
    pub interfaces: Vec<Ipv4Addr>,
    /// The broadcast addresses, with the UDP port.
    pub broadcast: Vec<SocketAddr>,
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
                    self.announce(message.as_bytes()).await;
                }
                _ = shutdown.changed() => break,
            }
        }
    }

    async fn announce(&self, message: &[u8]) {
        if let Some(group) = self.multicast {
            for interface in &self.interfaces {
                // `0.0.0.0` stands for the default interface, which the socket already uses.
                if !interface.is_unspecified()
                    && let Err(err) = SockRef::from(&self.socket).set_multicast_if_v4(interface)
                {
                    tracing::warn!(%interface, %err, "unable to use the multicast interface");
                    continue;
                }
                self.send(message, group).await;
            }
        }
        for &address in &self.broadcast {
            self.send(message, address).await;
        }
    }

    async fn send(&self, message: &[u8], destination: SocketAddr) {
        if let Err(err) = self.socket.send_to(message, destination).await {
            tracing::warn!(%destination, %err, "discovery packet broadcast error");
        }
    }

    /// A node on this machine is heard once per interface, from addresses of this machine that
    /// cannot all be connected to (e.g. a VPN tunnel): the default interface stands for them.
    fn reachable(&self, from: IpAddr) -> IpAddr {
        match (from, self.interfaces.last()) {
            (IpAddr::V4(ip), Some(default)) if self.interfaces.contains(&ip) => (*default).into(),
            _ => from,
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
        let address = self.reachable(from.ip().to_canonical()).to_string();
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
