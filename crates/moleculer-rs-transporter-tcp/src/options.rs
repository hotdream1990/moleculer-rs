// Ported from moleculerjs/moleculer src/transporters/tcp.js (options and `loadUrls`)

use std::time::Duration;

use moleculer_rs_core::{Error, Result, Value};

/// Settings of the TCP transporter. Names follow the Moleculer JS options.
///
/// The type is `#[non_exhaustive]`: build it with `TcpOptions::default()` and the setters, or
/// assign a public field on a value. A struct literal, or `..Default::default()`, does not
/// compile outside this crate.
///
/// ```
/// use moleculer_rs_transporter_tcp::TcpOptions;
///
/// // No UDP discovery: the nodes are listed, and this one listens on port 6000.
/// let options = TcpOptions::default()
///     .port(6000)
///     .udp_discovery(false)
///     .urls(["10.0.0.2:6000/node-2", "10.0.0.3:6000/node-3"]);
/// ```
#[derive(Debug, Clone)]
#[non_exhaustive]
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
    /// IPv4 address of the network interface for multicast; all but loopback when `None`.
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

impl TcpOptions {
    /// Sets the TCP port to listen on; `0` picks a random port, unless `urls` names this node.
    /// Default: 0.
    #[must_use]
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// Sets the known nodes as `host:port/nodeID`, for networks without UDP discovery; an entry
    /// may be a comma separated list, or `file://path` to a file that holds them. Default: none.
    #[must_use]
    pub fn urls<I: IntoIterator<Item = S>, S: Into<String>>(mut self, urls: I) -> Self {
        self.urls = urls.into_iter().map(Into::into).collect();
        self
    }

    /// Sets whether a node is reached by its host name; otherwise by its first IP address.
    /// Default: true.
    #[must_use]
    pub fn use_hostname(mut self, on: bool) -> Self {
        self.use_hostname = on;
        self
    }

    /// Sets whether nodes are found with UDP multicast and broadcast. Default: true.
    #[must_use]
    pub fn udp_discovery(mut self, on: bool) -> Self {
        self.udp_discovery = on;
        self
    }

    /// Sets the UDP port of the discovery. Default: 4445.
    #[must_use]
    pub fn udp_port(mut self, port: u16) -> Self {
        self.udp_port = port;
        self
    }

    /// Sets the multicast group of the discovery; empty turns multicast off. Default: `239.0.0.0`.
    #[must_use]
    pub fn udp_multicast(mut self, group: impl Into<String>) -> Self {
        self.udp_multicast = group.into();
        self
    }

    /// Sets the time to live of the multicast packets. Default: 1.
    #[must_use]
    pub fn udp_multicast_ttl(mut self, ttl: u32) -> Self {
        self.udp_multicast_ttl = ttl;
        self
    }

    /// Sets the IPv4 address of the network interface for multicast. Default: every IPv4
    /// interface except loopback.
    #[must_use]
    pub fn udp_bind_address(mut self, address: impl Into<String>) -> Self {
        self.udp_bind_address = Some(address.into());
        self
    }

    /// Sets the broadcast addresses to announce this node to, e.g. `192.168.1.255`. Default: none.
    #[must_use]
    pub fn udp_broadcast<I: IntoIterator<Item = S>, S: Into<String>>(
        mut self,
        addresses: I,
    ) -> Self {
        self.udp_broadcast = addresses.into_iter().map(Into::into).collect();
        self
    }

    /// Sets how often this node is announced. Default: 30 s.
    #[must_use]
    pub fn udp_period(mut self, period: Duration) -> Self {
        self.udp_period = period;
        self
    }

    /// Sets how many times this node is announced; `0` means no limit. Default: 0.
    #[must_use]
    pub fn udp_max_discovery(mut self, count: u32) -> Self {
        self.udp_max_discovery = count;
        self
    }

    /// Sets how often another node is asked what it knows; at least one second. Default: 2 s.
    #[must_use]
    pub fn gossip_period(mut self, period: Duration) -> Self {
        self.gossip_period = period;
        self
    }

    /// Sets the largest packet to accept, in bytes; `0` means no limit. Default: 1 MiB.
    #[must_use]
    pub fn max_packet_size(mut self, bytes: usize) -> Self {
        self.max_packet_size = bytes;
        self
    }

    /// Sets the largest number of open outgoing connections. Default: 32.
    #[must_use]
    pub fn max_connections(mut self, count: usize) -> Self {
        self.max_connections = count;
        self
    }

    /// Sets the address to listen on, an IP address or a host name. Default: all interfaces.
    #[must_use]
    pub fn bind_address(mut self, address: impl Into<String>) -> Self {
        self.bind_address = Some(address.into());
        self
    }

    /// Sets the size of the node table at which discovery, gossip and hello packets stop adding
    /// unknown nodes; `0` means no limit. Default: 4096.
    #[must_use]
    pub fn max_nodes(mut self, count: usize) -> Self {
        self.max_nodes = count;
        self
    }

    /// Sets the time a packet gets to arrive in full once it has started; `Duration::ZERO` turns
    /// it off. Default: 60 s.
    #[must_use]
    pub fn read_timeout(mut self, timeout: Duration) -> Self {
        self.read_timeout = timeout;
        self
    }

    /// Sets the largest number of open incoming connections; `0` means no limit. Default: 1024.
    #[must_use]
    pub fn max_incoming_connections(mut self, count: usize) -> Self {
        self.max_incoming_connections = count;
        self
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
