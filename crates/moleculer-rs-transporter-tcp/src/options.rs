// Ported from moleculerjs/moleculer src/transporters/tcp.js (options and `loadUrls`)

use std::time::Duration;

/// Settings of the TCP transporter. Names follow the Moleculer JS options.
#[derive(Debug, Clone)]
pub struct TcpOptions {
    /// TCP port to listen on. `0` picks a random port, unless `urls` names this node.
    pub port: u16,
    /// Known nodes as `host:port/nodeID`, for networks without UDP discovery.
    pub urls: Vec<String>,
    /// Finds nodes with UDP multicast.
    pub udp_discovery: bool,
    /// UDP port of the discovery.
    pub udp_port: u16,
    /// Multicast group of the discovery.
    pub udp_multicast: String,
    /// How often to announce this node.
    pub udp_period: Duration,
    /// How often to ask another node what it knows. At least one second.
    pub gossip_period: Duration,
    /// Largest packet to accept, in bytes. `0` means no limit.
    pub max_packet_size: usize,
    /// Largest number of open outgoing connections.
    pub max_connections: usize,
}

impl Default for TcpOptions {
    fn default() -> Self {
        Self {
            port: 0,
            urls: Vec::new(),
            udp_discovery: true,
            udp_port: 4445,
            udp_multicast: "239.0.0.0".into(),
            udp_period: Duration::from_secs(30),
            gossip_period: Duration::from_secs(2),
            max_packet_size: 1024 * 1024,
            max_connections: 32,
        }
    }
}

/// A node from `urls`.
pub(crate) struct Endpoint {
    pub node_id: String,
    pub host: String,
    pub port: u16,
}

impl Endpoint {
    /// Parses `[tcp://]host:port/nodeID`.
    pub fn parse(url: &str) -> Option<Self> {
        let url = url.trim().trim_start_matches("tcp://");
        let (addr, node_id) = url.split_once('/')?;
        let (host, port) = addr.rsplit_once(':')?;
        Some(Self {
            node_id: node_id.to_owned(),
            host: host.trim_matches(['[', ']']).to_owned(),
            port: port.parse().ok()?,
        })
    }
}
