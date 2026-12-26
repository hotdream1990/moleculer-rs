// Ported from moleculer-framework/protocol 5.0 and moleculerjs/moleculer src/packets.js

use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

use crate::{
    Error, Result, Serializer,
    error::or_default,
    wire::{any_obj, any_value, arc_str, flag, opt_arc_str, protocol_ver, truthy},
};

/// Version of Moleculer's protocol a node speaks. Every node of a cluster must speak the same
/// one, unless the nodes accept packets of other versions (`disable_version_check`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum ProtocolVersion {
    /// Moleculer 0.14. Packets have no `headers`; the markers of a stream travel in `meta`.
    V4,
    /// Moleculer 0.15.
    #[default]
    V5,
}

impl ProtocolVersion {
    /// The `ver` of a packet.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::V4 => "4",
            Self::V5 => "5",
        }
    }
}

/// Packet types, named by their topic command.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PacketType {
    /// `EVENT`
    Event,
    /// `REQ`
    Request,
    /// `RES`
    Response,
    /// `DISCOVER`
    Discover,
    /// `INFO`
    Info,
    /// `DISCONNECT`
    Disconnect,
    /// `HEARTBEAT`
    Heartbeat,
    /// `PING`
    Ping,
    /// `PONG`
    Pong,
}

impl PacketType {
    /// Command used in topic names, e.g. `REQ`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Event => "EVENT",
            Self::Request => "REQ",
            Self::Response => "RES",
            Self::Discover => "DISCOVER",
            Self::Info => "INFO",
            Self::Disconnect => "DISCONNECT",
            Self::Heartbeat => "HEARTBEAT",
            Self::Ping => "PING",
            Self::Pong => "PONG",
        }
    }
}

// Empty maps and `null` fields are left out when sending: Moleculer reads a missing field as
// empty (`payload.meta || {}`, `timeout != null`), and every packet gets smaller and cheaper.
type Obj = Map<String, Value>;

#[derive(Serialize, Deserialize)]
pub(crate) struct Header {
    #[serde(deserialize_with = "protocol_ver")]
    pub ver: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub sender: Arc<str>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct RequestPacket {
    #[serde(deserialize_with = "protocol_ver")]
    pub ver: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub sender: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub id: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub action: Arc<str>,
    #[serde(default, deserialize_with = "any_value")]
    pub params: Value,
    #[serde(
        default,
        deserialize_with = "any_obj",
        skip_serializing_if = "Map::is_empty"
    )]
    pub meta: Obj,
    #[serde(
        default,
        deserialize_with = "any_obj",
        skip_serializing_if = "Map::is_empty"
    )]
    pub headers: Obj,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timeout: Option<f64>,
    #[serde(default, deserialize_with = "or_default")]
    pub level: u32,
    #[serde(
        default,
        deserialize_with = "flag",
        skip_serializing_if = "Option::is_none"
    )]
    pub tracing: Option<bool>,
    #[serde(
        rename = "parentID",
        default,
        deserialize_with = "opt_arc_str",
        skip_serializing_if = "Option::is_none"
    )]
    pub parent_id: Option<Arc<str>>,
    #[serde(rename = "requestID", default, deserialize_with = "opt_arc_str")]
    pub request_id: Option<Arc<str>>,
    #[serde(
        default,
        deserialize_with = "opt_arc_str",
        skip_serializing_if = "Option::is_none"
    )]
    pub caller: Option<Arc<str>>,
    /// `true` on stream chunks, `false` on the last packet of a stream.
    #[serde(
        default,
        deserialize_with = "flag",
        skip_serializing_if = "Option::is_none"
    )]
    pub stream: Option<bool>,
    /// Position of a packet in its stream.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ResponsePacket {
    #[serde(deserialize_with = "protocol_ver")]
    pub ver: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub sender: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub id: Arc<str>,
    pub success: bool,
    #[serde(default, deserialize_with = "any_value")]
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<Error>,
    #[serde(
        default,
        deserialize_with = "any_obj",
        skip_serializing_if = "Map::is_empty"
    )]
    pub meta: Obj,
    #[serde(
        default,
        deserialize_with = "any_obj",
        skip_serializing_if = "Map::is_empty"
    )]
    pub headers: Obj,
    #[serde(
        default,
        deserialize_with = "flag",
        skip_serializing_if = "Option::is_none"
    )]
    pub stream: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seq: Option<u64>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct EventPacket {
    #[serde(deserialize_with = "protocol_ver")]
    pub ver: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub sender: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub id: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub event: Arc<str>,
    #[serde(default, deserialize_with = "any_value")]
    pub data: Value,
    pub groups: Option<Vec<String>>,
    #[serde(default, deserialize_with = "truthy")]
    pub broadcast: bool,
    #[serde(
        default,
        deserialize_with = "any_obj",
        skip_serializing_if = "Map::is_empty"
    )]
    pub meta: Obj,
    #[serde(
        default,
        deserialize_with = "any_obj",
        skip_serializing_if = "Map::is_empty"
    )]
    pub headers: Obj,
    #[serde(default, deserialize_with = "or_default")]
    pub level: u32,
    #[serde(
        default,
        deserialize_with = "flag",
        skip_serializing_if = "Option::is_none"
    )]
    pub tracing: Option<bool>,
    #[serde(
        rename = "parentID",
        default,
        deserialize_with = "opt_arc_str",
        skip_serializing_if = "Option::is_none"
    )]
    pub parent_id: Option<Arc<str>>,
    #[serde(rename = "requestID", default, deserialize_with = "opt_arc_str")]
    pub request_id: Option<Arc<str>>,
    #[serde(
        default,
        deserialize_with = "opt_arc_str",
        skip_serializing_if = "Option::is_none"
    )]
    pub caller: Option<Arc<str>>,
    #[serde(rename = "needAck", default, deserialize_with = "flag")]
    pub need_ack: Option<bool>,
}

#[derive(Default, Clone, Serialize, Deserialize)]
pub(crate) struct ClientInfo {
    #[serde(rename = "type", default, deserialize_with = "or_default")]
    pub kind: String,
    #[serde(default, deserialize_with = "or_default")]
    pub version: String,
    #[serde(rename = "langVersion", default, deserialize_with = "or_default")]
    pub lang_version: String,
    /// The version of `moleculer-rs-core`, when `version` is the one of the `moleculer-rs` crate.
    /// Without it a Rust node sends the version of the core as `version`, as core did before 1.5.
    #[serde(
        default,
        deserialize_with = "or_default",
        skip_serializing_if = "Option::is_none"
    )]
    pub core: Option<String>,
}

#[derive(Clone, Serialize, Deserialize)]
pub(crate) struct ServiceInfo {
    #[serde(deserialize_with = "arc_str")]
    pub name: Arc<str>,
    #[serde(default)]
    pub version: Value,
    #[serde(rename = "fullName", default, deserialize_with = "opt_arc_str")]
    pub full_name: Option<Arc<str>>,
    #[serde(default)]
    pub settings: Value,
    #[serde(default)]
    pub metadata: Value,
    #[serde(default)]
    pub dependencies: Value,
    #[serde(default, deserialize_with = "or_default")]
    pub actions: Obj,
    #[serde(default, deserialize_with = "or_default")]
    pub events: Obj,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct InfoPacket {
    #[serde(deserialize_with = "protocol_ver")]
    pub ver: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub sender: Arc<str>,
    #[serde(default, deserialize_with = "or_default")]
    pub services: Vec<ServiceInfo>,
    #[serde(rename = "ipList", default, deserialize_with = "or_default")]
    pub ip_list: Vec<String>,
    #[serde(default, deserialize_with = "or_default")]
    pub hostname: String,
    #[serde(default, deserialize_with = "or_default")]
    pub client: ClientInfo,
    #[serde(default, deserialize_with = "or_default")]
    pub config: Obj,
    #[serde(rename = "instanceID", default, deserialize_with = "or_default")]
    pub instance_id: String,
    #[serde(default, deserialize_with = "or_default")]
    pub metadata: Obj,
    #[serde(default, deserialize_with = "or_default")]
    pub seq: u64,
    /// TCP transporter port.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub port: Option<u16>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct HeartbeatPacket {
    #[serde(deserialize_with = "protocol_ver")]
    pub ver: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub sender: Arc<str>,
    /// CPU usage in percent; `null` when not measured.
    #[serde(default)]
    pub cpu: Option<f64>,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct PingPacket {
    #[serde(deserialize_with = "protocol_ver")]
    pub ver: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub sender: Arc<str>,
    #[serde(deserialize_with = "arc_str")]
    pub id: Arc<str>,
    pub time: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub arrived: Option<i64>,
}

/// Any packet payload, to read the version of one that is not valid.
#[derive(Deserialize)]
#[serde(transparent)]
pub(crate) struct Loose(#[serde(deserialize_with = "any_value")] pub Value);

/// A decoded incoming packet.
pub(crate) enum Packet {
    Event(EventPacket),
    Request(RequestPacket),
    Response(ResponsePacket),
    Discover(Header),
    Info(Box<InfoPacket>),
    Disconnect(Header),
    Heartbeat(HeartbeatPacket),
    Ping(PingPacket),
    Pong(PingPacket),
}

impl Packet {
    pub fn decode(kind: PacketType, data: &[u8], serializer: Serializer) -> Result<Self> {
        Ok(match kind {
            PacketType::Event => Self::Event(serializer.decode(data)?),
            PacketType::Request => Self::Request(serializer.decode(data)?),
            PacketType::Response => Self::Response(serializer.decode(data)?),
            PacketType::Discover => Self::Discover(serializer.decode(data)?),
            PacketType::Info => Self::Info(Box::new(serializer.decode(data)?)),
            PacketType::Disconnect => Self::Disconnect(serializer.decode(data)?),
            PacketType::Heartbeat => Self::Heartbeat(serializer.decode(data)?),
            PacketType::Ping => Self::Ping(serializer.decode(data)?),
            PacketType::Pong => Self::Pong(serializer.decode(data)?),
        })
    }

    /// Protocol version and sender node.
    pub fn header(&self) -> (&str, &Arc<str>) {
        match self {
            Self::Event(p) => (&p.ver, &p.sender),
            Self::Request(p) => (&p.ver, &p.sender),
            Self::Response(p) => (&p.ver, &p.sender),
            Self::Discover(h) | Self::Disconnect(h) => (&h.ver, &h.sender),
            Self::Info(p) => (&p.ver, &p.sender),
            Self::Heartbeat(p) => (&p.ver, &p.sender),
            Self::Ping(p) | Self::Pong(p) => (&p.ver, &p.sender),
        }
    }
}
