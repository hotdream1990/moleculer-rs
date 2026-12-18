// Ported from moleculerjs/moleculer src/service-broker.js and src/registry/registry.js (metrics)

use std::{collections::BTreeMap, sync::Arc};

use super::{Metric, MetricKind::*, MetricRegistry, constants::*, core::define};
use crate::ServiceBroker;

/// Broker, node and registry metrics, refreshed when services or nodes change.
pub(crate) struct BrokerMetrics {
    started: Arc<Metric>,
    local_services: Arc<Metric>,
    middlewares: Arc<Metric>,
    nodes: Arc<Metric>,
    nodes_online: Arc<Metric>,
    services: Arc<Metric>,
    service_endpoints: Arc<Metric>,
    actions: Arc<Metric>,
    action_endpoints: Arc<Metric>,
    events: Arc<Metric>,
    event_endpoints: Arc<Metric>,
}

impl BrokerMetrics {
    pub fn new(r: &MetricRegistry) -> Self {
        let info = |name, help, value: &str| {
            define(r, Info, name, help, "", &[], false).set_info(&[], value);
        };
        info(NODE_TYPE, "Moleculer implementation type", "rust");
        info(
            NODE_VERSIONS_MOLECULER,
            "Moleculer version number",
            env!("CARGO_PKG_VERSION"),
        );
        info(
            NODE_VERSIONS_PROTOCOL,
            "Moleculer protocol version",
            crate::ProtocolVersion::V5.as_str(),
        );
        info(BROKER_NAMESPACE, "Moleculer namespace", r.namespace());
        let gauge = |name, help, labels: &[&str]| define(r, Gauge, name, help, "", labels, false);
        Self {
            started: gauge(BROKER_STARTED, "ServiceBroker started", &[]),
            local_services: gauge(BROKER_LOCAL_SERVICES_TOTAL, "Number of local services", &[]),
            middlewares: gauge(BROKER_MIDDLEWARES_TOTAL, "Number of local middlewares", &[]),
            nodes: gauge(REGISTRY_NODES_TOTAL, "Number of registered nodes", &[]),
            nodes_online: gauge(REGISTRY_NODES_ONLINE_TOTAL, "Number of online nodes", &[]),
            services: gauge(
                REGISTRY_SERVICES_TOTAL,
                "Number of registered services",
                &[],
            ),
            service_endpoints: gauge(
                REGISTRY_SERVICE_ENDPOINTS_TOTAL,
                "Number of service endpoints",
                &["service"],
            ),
            actions: gauge(REGISTRY_ACTIONS_TOTAL, "Number of registered actions", &[]),
            action_endpoints: gauge(
                REGISTRY_ACTION_ENDPOINTS_TOTAL,
                "Number of action endpoints",
                &["action"],
            ),
            events: gauge(REGISTRY_EVENTS_TOTAL, "Number of registered events", &[]),
            event_endpoints: gauge(
                REGISTRY_EVENT_ENDPOINTS_TOTAL,
                "Number of event endpoints",
                &["event"],
            ),
        }
    }

    /// Reads the current state of the broker and its registry.
    pub fn update(&self, broker: &ServiceBroker) {
        self.started
            .set(&[], f64::from(u8::from(broker.is_started())));
        self.local_services
            .set(&[], broker.local_services().len() as f64);
        self.middlewares.set(&[], broker.middlewares().len() as f64);
        let (nodes, online) = broker.transit().map_or((1, 1), |t| t.node_counts());
        self.nodes.set(&[], nodes as f64);
        self.nodes_online.set(&[], online as f64);
        let (mut services, mut actions, mut events) =
            <(BTreeMap<_, _>, BTreeMap<_, _>, BTreeMap<_, _>)>::default();
        for svc in broker.registry().services() {
            *services.entry(svc.name.clone()).or_insert(0usize) += 1;
            for ep in &svc.actions {
                *actions.entry(ep.def.name.clone()).or_insert(0usize) += 1;
            }
            for ep in &svc.events {
                *events.entry(ep.def.name.clone()).or_insert(0usize) += 1;
            }
        }
        let fill = |total: &Metric, each: &Metric, label, map: BTreeMap<Arc<str>, usize>| {
            total.set(&[], map.len() as f64);
            for (name, count) in map {
                each.set(&[(label, &name)], count as f64);
            }
        };
        fill(&self.services, &self.service_endpoints, "service", services);
        fill(&self.actions, &self.action_endpoints, "action", actions);
        fill(&self.events, &self.event_endpoints, "event", events);
    }
}
