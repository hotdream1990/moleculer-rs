// Ported from moleculerjs/moleculer src/registry/registry.js and node-catalog.js (INFO)

use std::{
    collections::hash_map::Entry,
    sync::{Arc, atomic::Ordering},
    time::{Duration, Instant},
};

use serde_json::{Map, Value, json};

use super::{
    Transit, lock,
    nodes::{Admit, Node},
    remote_handler,
};
use crate::{
    ActionDef, CacheOptions, CircuitBreaker, EventDef, HandlerTracing, Result, RetryPolicy,
    ServiceBroker, Strategy, Visibility,
    action::{CircuitBreakerOptions, RetryOptions},
    packets::{ClientInfo, InfoPacket, PacketType, ServiceInfo},
    registry::{ActionEndpoint, EventEndpoint, ServiceEntry},
};

impl ServiceBroker {
    pub(crate) async fn send_info(&self, target: Option<&str>) -> Result<()> {
        let Some(transit) = self.transit() else {
            return Ok(());
        };
        transit
            .publish(PacketType::Info, target, &self.local_info(transit))
            .await
    }

    pub(super) fn local_info(&self, transit: &Transit) -> InfoPacket {
        let services = if self.is_started() {
            self.local_services_info()
        } else {
            Vec::new()
        };
        let port = transit.port.load(Ordering::Relaxed);
        InfoPacket {
            ver: transit.ver.clone(),
            sender: self.node_id_arc(),
            services,
            ip_list: local_ips().to_vec(),
            hostname: gethostname::gethostname().to_string_lossy().into_owned(),
            client: client(),
            config: Map::new(),
            instance_id: transit.instance_id.to_string(),
            metadata: self.options().metadata.clone(),
            seq: transit.seq.load(Ordering::Relaxed),
            port: (port != 0).then_some(port),
        }
    }

    /// Name of the transporter type for `$node.options`; `None` without one.
    pub(crate) fn transporter_name(&self) -> Option<String> {
        let transit = self.transit()?;
        Some(crate::internal::short_name(transit.tx.type_name()).to_owned())
    }

    /// Name of the serializer, as Moleculer spells it, for `$node.options`.
    pub(crate) fn serializer_name(&self) -> Option<&'static str> {
        use crate::Serializer;
        Some(match self.transit()?.serializer {
            Serializer::Json => "JSON",
            Serializer::JsonExt => "JSONExt",
            #[cfg(feature = "msgpack")]
            Serializer::MsgPack => "MsgPack",
            #[cfg(feature = "cbor")]
            Serializer::Cbor => "CBOR",
        })
    }

    pub(crate) fn local_services_info(&self) -> Vec<ServiceInfo> {
        let services = self.registry().services().into_iter().filter(|s| s.local);
        services.map(describe).collect()
    }

    pub(super) fn process_info(&self, info: InfoPacket) {
        let Some(transit) = self.transit() else {
            return;
        };
        if let Some(reason) = oversized(&info) {
            // Dropped whole: the node keeps the catalog it had.
            let sender: String = info.sender.chars().take(64).collect();
            tracing::warn!(node = %sender, reason, "node INFO dropped");
            return;
        }
        let catalog = lock(&transit.catalog);
        let register = {
            let mut nodes = lock(&transit.nodes);
            match self.admit_info(&mut nodes, &info) {
                Admit::Apply => {}
                Admit::Drop(reason) => {
                    drop(nodes);
                    let sender: String = info.sender.chars().take(64).collect();
                    tracing::warn!(node = %sender, reason, "node INFO dropped");
                    return;
                }
                Admit::Defer(wait) => {
                    let sender = info.sender.clone();
                    let first = (nodes.get_mut(&sender))
                        .is_some_and(|n| n.deferred.replace(info).is_none());
                    drop(nodes);
                    drop(catalog);
                    if first {
                        self.apply_info_later(sender, wait);
                    }
                    return;
                }
            }
            let (node, fresh) = match nodes.entry(info.sender.clone()) {
                Entry::Occupied(e) => (e.into_mut(), false),
                Entry::Vacant(e) => (e.insert(Node::new()), true),
            };
            node.hostname.clone_from(&info.hostname);
            node.ip_list.clone_from(&info.ip_list);
            node.client = info.client.clone();
            node.ver = Some(info.ver.clone());
            node.port = info.port;
            node.config = Value::Object(info.config.clone());
            node.metadata = Value::Object(info.metadata.clone());
            let reconnected = !fresh && !node.available;
            let seq = info.seq.max(1);
            let register =
                fresh || reconnected || seq > node.seq || info.instance_id != node.instance_id;
            node.available = true;
            node.offline_since = None;
            node.last_heartbeat = Instant::now();
            if register {
                node.seq = seq;
                node.instance_id.clone_from(&info.instance_id);
            }
            if fresh || reconnected {
                tracing::info!(node = %info.sender, "node connected");
            }
            let event = match fresh || reconnected {
                true => ("$node.connected", json!({ "reconnected": reconnected })),
                false => ("$node.updated", json!({})),
            };
            (register, event, node.to_value(&info.sender))
        };
        let (register, (name, mut event), node) = register;
        if register {
            let entries = self.remote_entries(&info.sender, &info.services);
            self.registry().replace_node(&info.sender, entries);
        }
        // As Moleculer: the services first, then the node event.
        if register {
            self.announce("$services.changed", json!({ "localService": false }));
        }
        event["node"] = node;
        self.announce(name, event);
    }

    fn remote_entries(&self, node_id: &Arc<str>, services: &[ServiceInfo]) -> Vec<ServiceEntry> {
        let handler = remote_handler();
        // Options of remote actions are merged over this broker's, as in Moleculer.
        let opts = self.options();
        let retry = RetryOptions::default().merged(opts);
        let breaker = CircuitBreakerOptions::default().merged(opts);
        let entry = |svc: &ServiceInfo| {
            let name = svc
                .full_name
                .clone()
                .unwrap_or_else(|| versioned(&svc.name, &svc.version));
            // Protected and private actions of other nodes are not callable from here.
            let visible = svc.actions.iter().filter_map(|(action, info)| {
                let visibility = Visibility::parse(info.get("visibility").and_then(Value::as_str));
                matches!(visibility, Visibility::Published | Visibility::Public)
                    .then_some((action, info, visibility))
            });
            let actions = visible.map(|(action, info, visibility)| {
                let def = ActionDef {
                    name: action.as_str().into(),
                    service: name.clone(),
                    // Milliseconds; 0 turns the caller's timeout off, as Moleculer does.
                    timeout: info
                        .get("timeout")
                        .and_then(Value::as_f64)
                        .filter(|ms| *ms >= 0.0)
                        .and_then(|ms| Duration::try_from_secs_f64(ms / 1000.0).ok()),
                    cache: CacheOptions::from_info(info.get("cache")),
                    params: info.get("params").filter(|p| p.is_object()).cloned(),
                    visibility,
                    bulkhead: None,
                    retry_policy: RetryPolicy::from_info(info.get("retryPolicy"), retry),
                    circuit_breaker: CircuitBreaker::from_info(info.get("circuitBreaker"), breaker),
                    tracing: None,
                    rest: info.get("rest").filter(|r| !r.is_null()).cloned(),
                    props: custom_props(info),
                    strategy: Strategy::from_info(
                        info.get("strategy"),
                        info.get("strategyOptions"),
                    ),
                    published: as_published(
                        info,
                        &[
                            "bulkhead",
                            "retryPolicy",
                            "circuitBreaker",
                            "cache",
                            "tracing",
                        ],
                    ),
                };
                let handler = self
                    .middlewares()
                    .iter()
                    .fold(handler.clone(), |h, mw| mw.remote_action(h, &def));
                Arc::new(ActionEndpoint::new(node_id.clone(), false, def, handler))
            });
            let events = svc.events.iter().map(|(event, def)| {
                let group = def.get("group").and_then(Value::as_str);
                let def = EventDef {
                    name: event.as_str().into(),
                    group: group.map_or_else(|| svc.name.clone(), Into::into),
                    service: name.clone(),
                    params: None,
                    bulkhead: None,
                    tracing: None,
                    strategy: Strategy::from_info(def.get("strategy"), def.get("strategyOptions")),
                    published: as_published(def, &["group", "params", "bulkhead", "tracing"]),
                };
                Arc::new(EventEndpoint {
                    node_id: node_id.clone(),
                    def,
                    handler: None,
                })
            });
            ServiceEntry {
                actions: actions.collect(),
                events: events.collect(),
                raw_name: svc.name.clone(),
                version: svc.version.clone(),
                node_id: node_id.clone(),
                local: false,
                settings: svc.settings.clone(),
                metadata: svc.metadata.clone(),
                dependencies: svc.dependencies.clone(),
                name,
            }
        };
        services.iter().map(entry).collect()
    }
}

/// What an INFO may announce. A real node is far below these.
const MAX_SERVICES: usize = 1_000;
/// Actions and events of all services of a node together.
const MAX_ENDPOINTS: usize = 20_000;
/// Length in bytes of a node ID, a service, action or event name, an event pattern or a group.
const MAX_NAME_LEN: usize = 512;

/// Why an INFO is too big to apply, if it is.
fn oversized(info: &InfoPacket) -> Option<&'static str> {
    let long = |s: &str| s.len() > MAX_NAME_LEN;
    if long(&info.sender) {
        return Some("node ID too long");
    }
    if info.services.len() > MAX_SERVICES {
        return Some("too many services");
    }
    let mut endpoints = 0;
    for svc in &info.services {
        endpoints += svc.actions.len() + svc.events.len();
        if endpoints > MAX_ENDPOINTS {
            return Some("too many actions and events");
        }
        let group_long = |def: &Value| def.get("group").and_then(Value::as_str).is_some_and(long);
        let long_name = long(&svc.name)
            || svc.full_name.as_deref().is_some_and(long)
            || svc.version.as_str().is_some_and(long)
            || svc.actions.keys().any(|name| long(name))
            || svc
                .events
                .iter()
                .any(|(name, def)| long(name) || group_long(def));
        if long_name {
            return Some("name too long");
        }
    }
    None
}

/// This machine's address on its default route, as the first entry of Moleculer's `ipList`
/// (TCP nodes connect to it). Connecting a UDP socket sends nothing; offline, it stays empty.
pub(super) fn local_ips() -> &'static [String] {
    static IPS: std::sync::OnceLock<Vec<String>> = std::sync::OnceLock::new();
    IPS.get_or_init(|| {
        let socket = std::net::UdpSocket::bind("0.0.0.0:0").ok();
        let addr = socket.and_then(|s| s.connect("8.8.8.8:80").and_then(|()| s.local_addr()).ok());
        addr.map(|a| a.ip())
            .filter(|ip| !ip.is_unspecified() && !ip.is_loopback())
            .map(|ip| vec![ip.to_string()])
            .unwrap_or_default()
    })
}

static PACKAGE_VERSION: std::sync::OnceLock<&str> = std::sync::OnceLock::new();

/// For the `moleculer-rs` crate only: its version, which nodes then publish as theirs.
#[doc(hidden)]
pub fn set_package_version(version: &'static str) {
    let _ = PACKAGE_VERSION.set(version);
}

/// This implementation, as sent in `INFO.client`.
pub(crate) fn client() -> ClientInfo {
    let core = env!("CARGO_PKG_VERSION");
    let package = PACKAGE_VERSION.get();
    ClientInfo {
        kind: "rust".into(),
        version: (*package.unwrap_or(&core)).into(),
        lang_version: env!("MOLECULER_RS_RUSTC_VERSION").into(),
        core: package.map(|_| core.into()),
    }
}

/// A service as published in `INFO.services`.
pub(crate) fn describe(s: ServiceEntry) -> ServiceInfo {
    let actions = s
        .actions
        .iter()
        .map(|a| (a.def.name.to_string(), action_info(&s.name, a)));
    let actions = actions.collect();
    let events = s
        .events
        .iter()
        .map(|e| (e.def.name.to_string(), event_info(e)));
    let events = events.collect();
    ServiceInfo {
        name: s.raw_name,
        version: s.version,
        full_name: Some(s.name),
        settings: or_empty(s.settings, json!({})),
        metadata: or_empty(s.metadata, json!({})),
        dependencies: or_empty(s.dependencies, json!([])),
        actions,
        events,
    }
}

/// An action as published, in `INFO.services[].actions` and `$node.actions`; `service` is
/// the full name of its service.
fn action_info(service: &str, a: &ActionEndpoint) -> Value {
    let raw = a
        .def
        .name
        .strip_prefix(&format!("{service}."))
        .unwrap_or(&a.def.name);
    let mut info = json!({ "name": a.def.name, "rawName": raw });
    if let Some(cache) = &a.def.cache {
        // A disabled cache is Moleculer's `cache: false`.
        let off = !cache.enabled && cache.keys.is_none() && cache.ttl.is_none();
        info["cache"] = match off && cache.lock.is_none() {
            true => false.into(),
            false => cache.to_info(),
        };
    }
    if let Some(params) = &a.def.params {
        info["params"] = params.clone();
    }
    if a.def.visibility != Visibility::Published {
        info["visibility"] = a.def.visibility.as_str().into();
    }
    if let Some(rest) = &a.def.rest {
        info["rest"] = rest.clone();
    }
    if let Some(timeout) = a.def.timeout {
        info["timeout"] = (timeout.as_millis() as u64).into();
    }
    if a.def.tracing == Some(HandlerTracing::Off) {
        info["tracing"] = false.into();
    }
    publish_strategy(&mut info, a.def.strategy.as_ref());
    if let Some(obj) = info.as_object_mut() {
        obj.extend(a.def.published.clone());
        for (key, value) in &a.def.props {
            obj.entry(key.as_str()).or_insert_with(|| value.clone());
        }
    }
    info
}

/// An event as published.
fn event_info(e: &EventEndpoint) -> Value {
    let mut info = json!({ "name": e.def.name });
    if let Some(params) = &e.def.params {
        info["params"] = params.clone();
    }
    if e.def.tracing == Some(HandlerTracing::Off) {
        info["tracing"] = false.into();
    }
    publish_strategy(&mut info, e.def.strategy.as_ref());
    if let Some(obj) = info.as_object_mut() {
        obj.extend(e.def.published.clone());
    }
    info
}

/// The listed keys of a published definition, as they came.
fn as_published(info: &Value, keys: &[&str]) -> Map<String, Value> {
    let found = keys
        .iter()
        .filter_map(|k| Some((k.to_string(), info.get(k)?.clone())));
    found.collect()
}

/// `strategy` and `strategyOptions` of an action or event that has its own.
fn publish_strategy(info: &mut Value, strategy: Option<&Strategy>) {
    let Some(strategy) = strategy else {
        return;
    };
    info["strategy"] = strategy.name().into();
    if let Some(options) = strategy.options_info() {
        info["strategyOptions"] = options;
    }
}

fn or_empty(value: Value, empty: Value) -> Value {
    if value.is_null() { empty } else { value }
}

fn versioned(name: &Arc<str>, version: &Value) -> Arc<str> {
    match version {
        Value::Number(v) => format!("v{v}.{name}").into(),
        Value::String(v) => format!("{v}.{name}").into(),
        _ => name.clone(),
    }
}

/// Keys of a published action other than the ones read into [`ActionDef`].
fn custom_props(info: &Value) -> Map<String, Value> {
    const KNOWN: [&str; 13] = [
        "name",
        "rawName",
        "cache",
        "params",
        "visibility",
        "bulkhead",
        "retryPolicy",
        "circuitBreaker",
        "rest",
        "timeout",
        "tracing",
        "strategy",
        "strategyOptions",
    ];
    let Some(obj) = info.as_object() else {
        return Map::new();
    };
    obj.iter()
        .filter(|(key, _)| !KNOWN.contains(&key.as_str()))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}
