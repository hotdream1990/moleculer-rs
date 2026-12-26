// Ported from moleculerjs/moleculer src/service-broker.js

use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use serde_json::{Map, Value};
use tokio::sync::watch;

use crate::{
    ActionDef, BrokerBuilder, Bulkhead, Cacher, CircuitBreaker, EventDef, Middleware,
    ProtocolVersion, RetryPolicy, Strategy, Tracer,
    metrics::{MetricRegistry, MetricsReporter},
    prepare::Prepared,
    registry::Registry,
    strategy::Hint,
    tracker::Tracker,
    transit::Transit,
};

/// Broker settings. Set them with [`BrokerBuilder`](crate::BrokerBuilder); the type is
/// `#[non_exhaustive]`, so a struct literal does not compile outside this crate.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct BrokerOptions {
    /// Nodes only see nodes in the same namespace.
    pub namespace: String,
    /// Unique node ID. Defaults to `<hostname>-<pid>`.
    pub node_id: String,
    /// Default request timeout. `None` means no timeout.
    pub request_timeout: Option<Duration>,
    /// Max depth of nested calls. `0` means unlimited.
    pub max_call_level: u32,
    /// Prefer endpoints on this node.
    pub prefer_local: bool,
    /// Leaves balancing to the transporter, as Moleculer's `disableBalancer`: calls without a
    /// node go to `REQB.<action>` and emits to `EVENTB.<group>.<event>` topics, each served
    /// by one node of a queue group. Local endpoints are still called directly. Every node of
    /// the cluster must use the same setting. Ignored, with a warning, when the transporter
    /// cannot balance (only NATS, AMQP and AMQP 1.0 can).
    pub disable_balancer: bool,
    /// Accepts packets of other protocol versions, as Moleculer's `disableVersionCheck`.
    pub disable_version_check: bool,
    /// Protocol version to speak: [`ProtocolVersion::V5`] (Moleculer 0.15, the default) or
    /// [`ProtocolVersion::V4`] (Moleculer 0.14). Moleculer rejects packets of another version
    /// unless it has `disableVersionCheck`, so a cluster with 0.14 nodes needs `V4` here. Version
    /// 4 has no request, response or event headers: they are not sent.
    pub protocol_version: ProtocolVersion,
    /// Load balancing strategy.
    pub strategy: Strategy,
    /// How often to send heartbeats.
    pub heartbeat_interval: Duration,
    /// A node without heartbeat for this long is considered gone.
    pub heartbeat_timeout: Duration,
    /// Retries failed calls. Off by default.
    pub retry_policy: Option<RetryPolicy>,
    /// Takes failing endpoints out of balancing. Off by default.
    pub circuit_breaker: Option<CircuitBreaker>,
    /// Limits concurrent local handler runs. Off by default.
    pub bulkhead: Option<Bulkhead>,
    /// How long a service waits for its dependencies; zero waits forever.
    pub dependency_timeout: Duration,
    /// Track running requests, so `stop` waits for them up to `shutdown_timeout`.
    pub tracking: bool,
    /// Longest wait for running requests on `stop`.
    pub shutdown_timeout: Duration,
    /// Pause after unpublishing services on `stop`, so other nodes stop sending requests.
    pub stop_delay: Duration,
    /// Most remote requests waiting for an answer; more fail with `QueueIsFullError`. `0`
    /// means no limit. Moleculer's `transit.maxQueueSize`.
    pub max_queue_size: usize,
    /// Largest binary chunk of a stream packet; bigger ones are split. `0` never splits.
    /// Moleculer's `transit.maxChunkSize`.
    pub max_chunk_size: usize,
    /// Services added or removed at run time are announced once no other change came for this
    /// long, so a burst makes one `INFO`; zero announces each change at once. Moleculer's
    /// `transit.serviceChangedDebounceTime`.
    pub service_changed_debounce_time: Duration,
    /// Published with the node (`metadata` in INFO and `$node.list`).
    pub metadata: Map<String, Value>,
    /// Fails `start` at once when the first transporter connect fails, instead of retrying
    /// every 5 s. Moleculer's `transit.disableReconnect`, which waits forever in that case.
    pub disable_reconnect: bool,
    /// Never marks a node offline for a missing heartbeat. Moleculer's
    /// `registry.discoverer.disableHeartbeatChecks`.
    pub disable_heartbeat_checks: bool,
    /// Keeps offline nodes in the node list forever. Moleculer's
    /// `registry.discoverer.disableOfflineNodeRemoving`.
    pub disable_offline_node_removing: bool,
    /// Offline nodes whose last heartbeat is older than this are forgotten; zero keeps them.
    /// Moleculer's `registry.discoverer.cleanOfflineNodesTimeout`.
    pub clean_offline_nodes_timeout: Duration,
    /// Most nodes that may be available at once. The INFO of a node past this is ignored, so a
    /// peer cannot make this node hold and rebuild the services of any number of nodes. Zero
    /// turns the limit off. Offline nodes count too, and the one that left first is forgotten
    /// to make room. Moleculer has no such limit. Default: 1000.
    pub max_nodes: usize,
    /// How often to look for the services a service depends on, and for
    /// [`wait_for_services`](ServiceBroker::wait_for_services). Moleculer's
    /// `dependencyInterval`.
    pub dependency_interval: Duration,
    /// Registers the `$node` service. Moleculer's `internalServices`.
    pub internal_services: bool,
    /// Validates action and event params against their schemas. Moleculer's `validator`.
    pub validator: bool,
    /// [`run`](ServiceBroker::run) leaves Ctrl+C and SIGTERM to the application, as Moleculer's
    /// `skipProcessEventRegistration` does for its process events.
    pub skip_process_event_registration: bool,
}

impl Default for BrokerOptions {
    fn default() -> Self {
        let host = gethostname::gethostname().to_string_lossy().to_lowercase();
        Self {
            namespace: String::new(),
            node_id: format!("{host}-{}", std::process::id()),
            request_timeout: None,
            max_call_level: 0,
            prefer_local: true,
            disable_balancer: false,
            disable_version_check: false,
            protocol_version: ProtocolVersion::default(),
            strategy: Strategy::default(),
            heartbeat_interval: Duration::from_secs(10),
            heartbeat_timeout: Duration::from_secs(30),
            retry_policy: None,
            circuit_breaker: None,
            bulkhead: None,
            dependency_timeout: Duration::ZERO,
            tracking: false,
            shutdown_timeout: Duration::from_secs(5),
            stop_delay: Duration::from_millis(100),
            max_queue_size: 50_000,
            max_chunk_size: 192 * 1024,
            service_changed_debounce_time: Duration::from_secs(1),
            metadata: Map::new(),
            disable_reconnect: false,
            disable_heartbeat_checks: false,
            disable_offline_node_removing: false,
            clean_offline_nodes_timeout: Duration::from_secs(600),
            max_nodes: 1_000,
            dependency_interval: Duration::from_secs(1),
            internal_services: true,
            validator: true,
            skip_process_event_registration: false,
        }
    }
}

pub(crate) struct Inner {
    pub options: BrokerOptions,
    pub node_id: Arc<str>,
    pub registry: Registry,
    /// Local services; changed at run time by `add_service` and `remove_service`.
    pub services: Mutex<Vec<Arc<Prepared>>>,
    pub middlewares: Vec<Arc<dyn Middleware>>,
    /// Outgoing call, emit and broadcast, when a middleware wraps them.
    pub outgoing: crate::outgoing::Outgoing,
    /// How many of `middlewares` are the user's: they wrap innermost.
    pub user_middlewares: usize,
    pub uid_generator: Option<crate::builder::UidGenerator>,
    pub error_regenerator: Option<crate::builder::ErrorRegenerator>,
    pub cacher: Option<Arc<dyn Cacher>>,
    pub metrics: Option<MetricRegistry>,
    pub reporters: Vec<Arc<dyn MetricsReporter>>,
    pub tracer: Option<Tracer>,
    pub tracker: Option<Arc<Tracker>>,
    pub transit: Option<Transit>,
    /// Identifies this run of the broker; published in INFO packets.
    pub instance_id: Arc<str>,
    pub started: AtomicBool,
    /// Set while `start` starts the services: a service added then is started at once.
    pub starting: AtomicBool,
    /// Set once services are unpublished on `stop`: requests from other nodes are refused and
    /// their events dropped, as Moleculer's `broker.stopping`.
    pub stopping: AtomicBool,
    /// Counts stops, so a `start` that one of them overtakes gives up.
    pub stops: watch::Sender<u64>,
    /// Held by the running `start`, and by the running `stop`.
    pub start_turn: tokio::sync::Mutex<()>,
    pub stop_turn: tokio::sync::Mutex<()>,
    /// Set once the transporter is connected, and once the metrics reporters and the tracer
    /// run, until `stop`.
    pub linked: AtomicBool,
    pub reporting: AtomicBool,
    /// `true` once `stop` has finished; what [`ServiceBroker::run`] waits for.
    pub stopped: watch::Sender<bool>,
    /// Why the broker stopped itself, when it did (a nodeID conflict).
    pub fatal: Mutex<Option<String>>,
}

/// Hosts services and routes calls and events. Cheap to clone.
#[derive(Clone)]
pub struct ServiceBroker(pub(crate) Arc<Inner>);

impl ServiceBroker {
    /// Starts building a broker.
    pub fn builder() -> BrokerBuilder {
        BrokerBuilder::default()
    }

    /// This node's ID.
    pub fn node_id(&self) -> &str {
        &self.0.node_id
    }

    /// Broker settings.
    pub fn options(&self) -> &BrokerOptions {
        &self.0.options
    }

    /// The cacher set with [`BrokerBuilder::cacher`], e.g. to `clean` it.
    pub fn cacher(&self) -> Option<&Arc<dyn Cacher>> {
        self.0.cacher.as_ref()
    }

    /// The metric registry, when metrics are enabled with [`BrokerBuilder::metrics`], e.g. to
    /// register custom metrics.
    pub fn metrics(&self) -> Option<&MetricRegistry> {
        self.0.metrics.as_ref()
    }

    /// Runs `f` on the definition of a known action (this node's first), e.g. to read its
    /// visibility or custom properties as an API gateway does; `None` for an unknown action.
    pub fn with_action<R>(&self, name: &str, f: impl FnOnce(&ActionDef) -> R) -> Option<R> {
        self.0.registry.with_action(name, f)
    }

    /// The tracer, when tracing is enabled with [`BrokerBuilder::tracing`], e.g. to start
    /// spans of your own.
    pub fn tracer(&self) -> Option<&Tracer> {
        self.0.tracer.as_ref()
    }

    /// Identifies this run of the broker, as Moleculer's `instanceID`: it changes on every
    /// restart of the process, and other nodes use it to notice one.
    pub fn instance_id(&self) -> &str {
        &self.0.instance_id
    }

    /// Whether the broker is started: `start` has finished and `stop` has not begun.
    pub fn is_started(&self) -> bool {
        self.0.started.load(Ordering::Acquire)
    }

    /// Whether any node, this one included, has a handler for the event or a pattern that
    /// matches it, as Moleculer's `hasEventListener`.
    pub fn has_event_listener(&self, event: &str) -> bool {
        !self.event_listeners(event).is_empty()
    }

    /// The handlers of every node that listen to the event, as Moleculer's
    /// `getEventListeners`.
    pub fn event_listeners(&self, event: &str) -> Vec<EventListener> {
        let endpoints = self
            .0
            .registry
            .events(event, &[], true, false, &Hint::none());
        let listeners = endpoints.iter().map(|ep| EventListener {
            node_id: ep.node_id.clone(),
            local: ep.handler.is_some(),
            def: ep.def.clone(),
        });
        listeners.collect()
    }

    pub(crate) fn node_id_arc(&self) -> Arc<str> {
        self.0.node_id.clone()
    }

    pub(crate) fn registry(&self) -> &Registry {
        &self.0.registry
    }

    pub(crate) fn middlewares(&self) -> &[Arc<dyn Middleware>] {
        &self.0.middlewares
    }

    pub(crate) fn transit(&self) -> Option<&Transit> {
        self.0.transit.as_ref()
    }
}

/// A subscription to an event, as [`ServiceBroker::event_listeners`] lists it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct EventListener {
    /// Node that runs the handler.
    pub node_id: Arc<str>,
    /// Whether that is this node.
    pub local: bool,
    /// The subscribed event name or pattern, group and service.
    pub def: EventDef,
}
