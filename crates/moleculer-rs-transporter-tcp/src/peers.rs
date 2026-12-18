//! What packets from the network may tell this node about other nodes. The transporter has no
//! authentication, so an announcement never changes where a connected node is reached.

use std::net::IpAddr;

use moleculer_rs_core::{ClusterNode, Value};

const MAX_HOST_LEN: usize = 253;
const MAX_LABEL_LEN: usize = 63;

/// Whether a table of `count` nodes takes one more. `max_nodes` of `0` means no limit.
pub(crate) fn has_room(count: usize, max_nodes: usize) -> bool {
    max_nodes == 0 || count < max_nodes
}

/// An IP address or host name that is worth a connection attempt.
pub(crate) fn valid_host(host: &str) -> bool {
    if let Ok(ip) = host.parse::<IpAddr>() {
        let broadcast = matches!(ip, IpAddr::V4(v4) if v4.is_broadcast());
        return !(ip.is_unspecified() || ip.is_multicast() || broadcast);
    }
    let name = host.strip_suffix('.').unwrap_or(host);
    name.len() <= MAX_HOST_LEN
        && name.split('.').all(|label| {
            (1..=MAX_LABEL_LEN).contains(&label.len())
                && label
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
        })
}

pub(crate) fn valid_endpoint(host: &str, port: u16) -> bool {
    port != 0 && valid_host(host)
}

/// The INFO of node `known` (or of an unknown node, `None`) as far as gossip may use it.
/// A connected node keeps the address it has. Otherwise unusable addresses are dropped, and
/// the INFO is refused (`None`) when no address or no port is left.
pub(crate) fn vet_info(known: Option<&ClusterNode>, mut info: Value) -> Option<Value> {
    let fields = info.as_object_mut()?;
    if let Some(node) = known.filter(|n| n.available) {
        fields.insert("hostname".into(), node.hostname.clone().into());
        fields.insert("ipList".into(), node.ip_list.clone().into());
        match node.port {
            Some(port) => fields.insert("port".into(), port.into()),
            None => fields.remove("port"),
        };
        return Some(info);
    }
    let port = fields.get("port").and_then(Value::as_u64);
    port.and_then(|p| u16::try_from(p).ok())
        .filter(|p| *p != 0)?;
    let hostname = fields.get("hostname").and_then(Value::as_str);
    let hostname = hostname
        .filter(|h| valid_host(h))
        .unwrap_or_default()
        .to_owned();
    let ips: Vec<Value> = match fields.get("ipList").and_then(Value::as_array) {
        Some(list) => list
            .iter()
            .filter(|ip| ip.as_str().is_some_and(valid_host))
            .cloned()
            .collect(),
        None => Vec::new(),
    };
    if hostname.is_empty() && ips.is_empty() {
        return None;
    }
    fields.insert("hostname".into(), hostname.into());
    fields.insert("ipList".into(), ips.into());
    Some(info)
}
