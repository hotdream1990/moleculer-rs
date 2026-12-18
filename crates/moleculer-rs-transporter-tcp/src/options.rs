// Ported from moleculerjs/moleculer src/transporters/tcp.js (options and `loadUrls`)

use std::time::Duration;

use moleculer_rs_core::{Error, Result, Value};

/// Settings of the TCP transporter. Names follow the Moleculer JS options.
#[derive(Debug, Clone)]
pub struct TcpOptions {
    /// TCP port to listen on. `0` picks a random port, unless `urls` names this node.
    pub port: u16,
    /// Known nodes as `host:port/nodeID`, for networks without UDP discovery. An entry may
    /// hold several, separated by commas, or be `file://path` to a file with a JSON array, a
    /// JSON object `{"nodeID": "host:port"}` or one URL per line.
    pub urls: Vec<String>,
    /// Whether to reach a node by its host name; otherwise by its first IP address.
    pub use_hostname: bool,
    /// Finds nodes with UDP multicast and broadcast.
    pub udp_discovery: bool,
    /// UDP port of the discovery.
    pub udp_port: u16,
    /// Multicast group of the discovery. Empty turns multicast off.
    pub udp_multicast: String,
    /// Time to live of the multicast packets.
    pub udp_multicast_ttl: u32,
    /// IPv4 address of the network interface for multicast; the default one when `None`.
    pub udp_bind_address: Option<String>,
    /// Broadcast addresses to announce this node to, e.g. `192.168.1.255`. None by default.
    pub udp_broadcast: Vec<String>,
    /// How often to announce this node.
    pub udp_period: Duration,
    /// How many times to announce this node. `0` means no limit.
    pub udp_max_discovery: u32,
    /// How often to ask another node what it knows. At least one second.
    pub gossip_period: Duration,
    /// Largest packet to accept, in bytes. `0` means no limit.
    pub max_packet_size: usize,
    /// Largest number of open outgoing connections.
    pub max_connections: usize,
    /// Address to listen on: an IP address or a host name. `None` listens on all interfaces,
    /// because the transporter exists to reach nodes on other hosts. There is no TLS or
    /// authentication, so expect a private network, or bind to the address of one interface.
    pub bind_address: Option<String>,
    /// Size of the node table at which UDP discovery, gossip and hello packets stop adding
    /// unknown nodes. `0` means no limit. Nodes from `urls` are always added.
    pub max_nodes: usize,
    /// Time a packet gets to arrive in full once it has started, and the first one on a new
    /// connection (a peer says hello at once). `Duration::ZERO` turns it off. Behaviour
    /// change: Moleculer JS has no such limit.
    pub read_timeout: Duration,
    /// Largest number of open incoming connections; later ones are closed at once. `0` means
    /// no limit. Behaviour change: Moleculer JS has no such limit.
    pub max_incoming_connections: usize,
}

impl Default for TcpOptions {
    fn default() -> Self {
        Self {
            port: 0,
            urls: Vec::new(),
            use_hostname: true,
            udp_discovery: true,
            udp_port: 4445,
            udp_multicast: "239.0.0.0".into(),
            udp_multicast_ttl: 1,
            udp_bind_address: None,
            udp_broadcast: Vec::new(),
            udp_period: Duration::from_secs(30),
            udp_max_discovery: 0,
            gossip_period: Duration::from_secs(2),
            max_packet_size: 1024 * 1024,
            max_connections: 32,
            bind_address: None,
            max_nodes: 4096,
            read_timeout: Duration::from_secs(60),
            max_incoming_connections: 1024,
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

/// The nodes of `urls`, with `file://` entries read and comma lists split. Entries that are not
/// `host:port/nodeID` are logged and left out.
pub(crate) fn endpoints(urls: &[String]) -> Result<Vec<Endpoint>> {
    let mut list = Vec::new();
    for url in urls {
        match url.trim().strip_prefix("file://") {
            Some(path) => list.extend(read_file(path)?),
            None => list.extend(url.split(',').map(str::to_owned)),
        }
    }
    Ok(list
        .iter()
        .filter(|url| !url.trim().is_empty())
        .filter_map(|url| {
            let endpoint = Endpoint::parse(url);
            if endpoint.is_none() {
                tracing::warn!(url, "invalid endpoint URL, expected host:port/nodeID");
            }
            endpoint
        })
        .collect())
}

fn read_file(path: &str) -> Result<Vec<String>> {
    let fail = |err: &dyn std::fmt::Display| Error::server(format!("TCP: urls file {path}: {err}"));
    let text = std::fs::read_to_string(path).map_err(|e| fail(&e))?;
    let text = text.trim();
    if !text.starts_with(['{', '[']) {
        return Ok(text.lines().map(|line| line.trim().to_owned()).collect());
    }
    let string = |v: &Value| v.as_str().unwrap_or_default().to_owned();
    match serde_json::from_str::<Value>(text).map_err(|e| fail(&e))? {
        Value::Array(list) => Ok(list.iter().map(string).collect()),
        Value::Object(map) => Ok(map
            .iter()
            .map(|(id, s)| format!("{}/{id}", string(s)))
            .collect()),
        _ => Ok(Vec::new()),
    }
}
