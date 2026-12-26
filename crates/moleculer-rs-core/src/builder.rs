// Ported from moleculerjs/moleculer src/service-broker.js (options and service creation)

use std::{
    future::Future,
    sync::{Arc, Mutex, atomic::AtomicBool},
    time::Duration,
};

use serde_json::{Map, Value};
use tokio::sync::watch;

use crate::{
    BrokerOptions, Bulkhead, Cacher, CircuitBreaker, Error, ErrorInfo, Middleware, Result,
    RetryPolicy, Serializer, Service, ServiceBroker, Strategy, Tracer, Tracing, Transporter,
    broker::Inner,
    cacher::CacherMiddleware,
    error_handler::{ErrorHandler, ErrorHandlerMiddleware},
    metrics::{MetricRegistry, MetricsMiddleware, MetricsOptions, MetricsReporter},
    middleware::Timeout,
    pattern::matches,
    prepare::{Prepared, prepare_with},
    registry::Registry,
    services::SHARED_NAME,
    tracer::TracingMiddleware,
    tracker::{Tracker, Tracking},
    transit::Transit,
};

/// Builder of [`ServiceBroker`].
#[derive(Default)]
pub struct BrokerBuilder {
    options: BrokerOptions,
    services: Vec<Service>,
    service_filter: Vec<String>,
    middlewares: Vec<Arc<dyn Middleware>>,
    transporter: Option<Arc<dyn Transporter>>,
    cacher: Option<Arc<dyn Cacher>>,
    tracing: Option<Tracing>,
    serializer: Serializer,
    metrics: bool,
    metrics_options: MetricsOptions,
    reporters: Vec<Arc<dyn MetricsReporter>>,
    uid_generator: Option<UidGenerator>,
    error_regenerator: Option<ErrorRegenerator>,
    error_handler: Option<ErrorHandler>,
}

impl std::fmt::Debug for BrokerBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BrokerBuilder")
            .field("node_id", &self.options.node_id)
            .field("namespace", &self.options.namespace)
            .field("services", &self.services.len())
            .field("middlewares", &self.middlewares.len())
            .field("transporter", &self.transporter.is_some())
            .finish_non_exhaustive()
    }
}

/// Makes context, event and ping IDs; see [`BrokerBuilder::uid_generator`].
pub(crate) type UidGenerator = Arc<dyn Fn() -> String + Send + Sync>;
/// Rebuilds an error received from another node; see [`BrokerBuilder::error_regenerator`].
pub(crate) type ErrorRegenerator = Arc<dyn Fn(Error) -> Error + Send + Sync>;

impl BrokerBuilder {
    /// Sets the node ID.
    pub fn node_id(mut self, node_id: impl Into<String>) -> Self {
        self.options.node_id = node_id.into();
        self
    }

    /// Sets the namespace.
    pub fn namespace(mut self, namespace: impl Into<String>) -> Self {
        self.options.namespace = namespace.into();
        self
    }

    /// Sets the default request timeout.
    pub fn request_timeout(mut self, timeout: Duration) -> Self {
        self.options.request_timeout = Some(timeout);
        self
    }

    /// Limits the depth of nested calls.
    pub fn max_call_level(mut self, level: u32) -> Self {
        self.options.max_call_level = level;
        self
    }

    /// Whether to prefer endpoints on this node. Default: `true`.
    pub fn prefer_local(mut self, prefer: bool) -> Self {
        self.options.prefer_local = prefer;
        self
    }

    /// Accepts packets of other protocol versions; see [`BrokerOptions::disable_version_check`].
    pub fn disable_version_check(mut self, disable: bool) -> Self {
        self.options.disable_version_check = disable;
        self
    }

    /// Speaks the protocol of Moleculer 0.14 or 0.15; see [`BrokerOptions::protocol_version`].
    pub fn protocol_version(mut self, version: crate::ProtocolVersion) -> Self {
        self.options.protocol_version = version;
        self
    }

    /// Leaves balancing to the transporter; see [`BrokerOptions::disable_balancer`].
    pub fn disable_balancer(mut self, disable: bool) -> Self {
        self.options.disable_balancer = disable;
        self
    }

    /// Sets the load balancing strategy.
    pub fn strategy(mut self, strategy: Strategy) -> Self {
        self.options.strategy = strategy;
        self
    }

    /// Connects nodes through a transporter. Without one, the broker is local only.
    pub fn transporter(mut self, transporter: impl Transporter) -> Self {
        self.transporter = Some(Arc::new(transporter));
        self
    }

    /// Sets the packet serializer. Default: JSON.
    pub fn serializer(mut self, serializer: Serializer) -> Self {
        self.serializer = serializer;
        self
    }

    /// Sets the heartbeat interval; zero turns heartbeats and node checks off. Default: 10 s.
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.options.heartbeat_interval = interval;
        self
    }

    /// Sets the heartbeat timeout. Default: 30 s.
    pub fn heartbeat_timeout(mut self, timeout: Duration) -> Self {
        self.options.heartbeat_timeout = timeout;
        self
    }

    /// Retries failed calls. See [`RetryPolicy`].
    pub fn retry_policy(mut self, policy: RetryPolicy) -> Self {
        self.options.retry_policy = Some(policy);
        self
    }

    /// Takes failing endpoints out of balancing. See [`CircuitBreaker`].
    pub fn circuit_breaker(mut self, breaker: CircuitBreaker) -> Self {
        self.options.circuit_breaker = Some(breaker);
        self
    }

    /// How long a service waits for its dependencies before failing the start. Default:
    /// forever.
    pub fn dependency_timeout(mut self, timeout: Duration) -> Self {
        self.options.dependency_timeout = timeout;
        self
    }

    /// Makes `stop` wait for running requests and events, up to `shutdown_timeout`.
    pub fn tracking(mut self, shutdown_timeout: Duration) -> Self {
        self.options.tracking = true;
        self.options.shutdown_timeout = shutdown_timeout;
        self
    }

    /// Limits concurrent local handler runs. See [`Bulkhead`].
    pub fn bulkhead(mut self, bulkhead: Bulkhead) -> Self {
        self.options.bulkhead = Some(bulkhead);
        self
    }

    /// Caches results of actions that have [`Action::cache`](crate::Action::cache) set.
    pub fn cacher(mut self, cacher: impl Cacher) -> Self {
        self.cacher = Some(Arc::new(cacher));
        self
    }

    /// Collects request and event metrics, readable through [`ServiceBroker::metrics`]. Off by default.
    pub fn metrics(mut self, enabled: bool) -> Self {
        self.metrics = enabled;
        self
    }

    /// Settings of the metric registry (process metrics, collect interval, default buckets and
    /// quantiles). Enables metrics.
    pub fn metrics_options(mut self, options: MetricsOptions) -> Self {
        self.metrics = true;
        self.metrics_options = options;
        self
    }

    /// Exports metrics through a reporter, e.g. Prometheus. Enables metrics.
    pub fn metrics_reporter(mut self, reporter: impl MetricsReporter) -> Self {
        self.metrics = true;
        self.reporters.push(Arc::new(reporter));
        self
    }

    /// Traces actions (and optionally events) into spans, sampled and sent to the exporters
    /// of `tracing`. Off by default. A trace continues across Moleculer nodes.
    pub fn tracing(mut self, tracing: Tracing) -> Self {
        self.tracing = Some(tracing);
        self
    }

    /// Makes the context, event and ping IDs instead of random UUIDs, as Moleculer's
    /// `uidGenerator`. Request IDs follow, since a root call's request ID is its context ID.
    pub fn uid_generator(mut self, generate: impl Fn() -> String + Send + Sync + 'static) -> Self {
        self.uid_generator = Some(Arc::new(generate));
        self
    }

    /// Rebuilds every error received from another node, as Moleculer's `errorRegenerator`,
    /// e.g. to map custom error names to codes.
    pub fn error_regenerator(
        mut self,
        rebuild: impl Fn(Error) -> Error + Send + Sync + 'static,
    ) -> Self {
        self.error_regenerator = Some(Arc::new(rebuild));
        self
    }

    /// Sets the global error handler, as Moleculer's `errorHandler`. It gets every error of a
    /// local action, a remote action request and a local event handler, with where it
    /// happened. Return a value to swallow the error (an event handler's value is dropped),
    /// or an error, usually the same, to raise it further. Without a handler errors are
    /// raised as they are. A call that finds no endpoint does not reach it.
    ///
    /// Retries and fallbacks wrap the handlers, so the handler also sees the failed attempts
    /// that are retried. It costs a copy of the [`Context`](crate::Context) per request,
    /// so set it only when needed.
    pub fn error_handler<F, Fut>(mut self, handler: F) -> Self
    where
        F: Fn(Error, ErrorInfo) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<Value>> + Send + 'static,
    {
        self.error_handler = Some(crate::error_handler::boxed(handler));
        self
    }

    /// Fails `start` with the error when the first transporter connect fails. By default
    /// the broker logs a warning and tries again every 5 s until it connects or `stop` is
    /// called. Moleculer's `transit.disableReconnect`, which waits forever instead.
    pub fn disable_reconnect(mut self, disable: bool) -> Self {
        self.options.disable_reconnect = disable;
        self
    }

    /// Never marks a node offline for a missing heartbeat. Default: `false`. Moleculer's
    /// `registry.discoverer.disableHeartbeatChecks`.
    pub fn disable_heartbeat_checks(mut self, disable: bool) -> Self {
        self.options.disable_heartbeat_checks = disable;
        self
    }

    /// Keeps offline nodes in the node list forever. Default: `false`. Moleculer's
    /// `registry.discoverer.disableOfflineNodeRemoving`.
    pub fn disable_offline_node_removing(mut self, disable: bool) -> Self {
        self.options.disable_offline_node_removing = disable;
        self
    }

    /// Forgets offline nodes whose last heartbeat is older than this; zero keeps them.
    /// Default: 10 minutes. Moleculer's `registry.discoverer.cleanOfflineNodesTimeout`.
    pub fn clean_offline_nodes_timeout(mut self, timeout: Duration) -> Self {
        self.options.clean_offline_nodes_timeout = timeout;
        self
    }

    /// Sets [`BrokerOptions::max_nodes`], the most nodes that may be available at once; zero
    /// turns the limit off. Default: 1000.
    pub fn max_nodes(mut self, max: usize) -> Self {
        self.options.max_nodes = max;
        self
    }

    /// How often to look for the services that a service depends on and that
    /// [`wait_for_services`](ServiceBroker::wait_for_services) waits for. Default: 1 s, as
    /// Moleculer's `dependencyInterval`.
    pub fn dependency_interval(mut self, interval: Duration) -> Self {
        self.options.dependency_interval = interval;
        self
    }

    /// Registers the `$node` service. Default: `true`. Moleculer's `internalServices`.
    pub fn internal_services(mut self, enabled: bool) -> Self {
        self.options.internal_services = enabled;
        self
    }

    /// Validates action and event params against their `params` schemas. Default: `true`.
    /// A schema that does not compile fails [`start`](ServiceBroker::start). Moleculer's
    /// `validator`.
    pub fn validator(mut self, enabled: bool) -> Self {
        self.options.validator = enabled;
        self
    }

    /// Adds a service, or a type made into one by `#[service]`.
    pub fn service(mut self, service: impl Into<Service>) -> Self {
        self.services.push(service.into());
        self
    }

    /// Starts only the added services whose name or versioned name (`v2.users`) matches one of
    /// the patterns, as the `SERVICES` variable of moleculer-runner picks the services to load.
    /// A pattern takes `?`, `*` and `**` as event names do, and `!pattern` leaves matching
    /// services out. Only `!` patterns start every service but those. No patterns, the
    /// default, starts them all. Services added at run time are not filtered.
    pub fn only_services(mut self, patterns: impl IntoIterator<Item = impl Into<String>>) -> Self {
        self.service_filter = patterns.into_iter().map(Into::into).collect();
        self
    }

    /// Makes [`run`](ServiceBroker::run) skip Ctrl+C and SIGTERM, so the application handles
    /// signals and calls [`stop`](ServiceBroker::stop) itself. Moleculer's
    /// `skipProcessEventRegistration`. Default: `false`.
    pub fn skip_process_event_registration(mut self, skip: bool) -> Self {
        self.options.skip_process_event_registration = skip;
        self
    }

    /// Most remote requests waiting for an answer; `0` means no limit. Default 50 000.
    pub fn max_queue_size(mut self, size: usize) -> Self {
        self.options.max_queue_size = size;
        self
    }

    /// Largest binary chunk of a stream packet; `0` never splits. Default 192 KiB: the JSON
    /// serializer writes a byte as up to four characters, so a chunk of 256 KiB (the default of
    /// Moleculer JS) can pass the 1 MiB message limit of NATS.
    pub fn max_chunk_size(mut self, size: usize) -> Self {
        self.options.max_chunk_size = size;
        self
    }

    /// Wait before announcing services added or removed at run time, so a burst of them makes
    /// one `INFO`; zero announces each at once. Default 1 s.
    pub fn service_changed_debounce_time(mut self, wait: Duration) -> Self {
        self.options.service_changed_debounce_time = wait;
        self
    }

    /// Pause after unpublishing services on `stop`, so other nodes stop sending requests.
    /// Default 100 ms.
    pub fn stop_delay(mut self, delay: Duration) -> Self {
        self.options.stop_delay = delay;
        self
    }

    /// Metadata published with this node, as Moleculer's broker `metadata` option.
    pub fn metadata(mut self, metadata: Map<String, Value>) -> Self {
        self.options.metadata = metadata;
        self
    }

    /// Adds a middleware.
    pub fn middleware(mut self, middleware: impl Middleware) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// Builds the broker and runs it until Ctrl+C or SIGTERM: `build().run()`, for a `main` that
    /// does not need the broker. See [`ServiceBroker::run`].
    pub async fn run(self) -> crate::Result<()> {
        self.build().run().await
    }

    /// Builds the broker. Middlewares wrap the handlers here, once.
    pub fn build(self) -> ServiceBroker {
        crate::health::mark_start();
        let mut middlewares = self.middlewares;
        let user = middlewares.len();
        // Always in place, off unless set: an action may have a bulkhead of its own.
        let bulkhead = self.options.bulkhead.unwrap_or(Bulkhead {
            enabled: false,
            ..Bulkhead::default()
        });
        middlewares.push(Arc::new(bulkhead));
        if let Some(cacher) = &self.cacher {
            cacher.init(&self.options.namespace);
            middlewares.push(Arc::new(CacherMiddleware(cacher.clone())));
        }
        let tracker = self.options.tracking.then(Arc::<Tracker>::default);
        if let Some(tracker) = &tracker {
            middlewares.push(Arc::new(Tracking(tracker.clone())));
        }
        middlewares.push(Arc::new(Timeout(self.options.request_timeout)));
        if let Some(handler) = self.error_handler {
            middlewares.push(Arc::new(ErrorHandlerMiddleware(handler)));
        }
        let tracer = self.tracing.map(Tracer::new);
        if let Some(tracer) = &tracer {
            middlewares.push(Arc::new(TracingMiddleware(tracer.clone())));
        }
        let metrics = self.metrics.then(|| {
            MetricRegistry::with_options(
                &self.options.namespace,
                &self.options.node_id,
                self.metrics_options,
            )
        });
        if let Some(registry) = &metrics {
            middlewares.push(Arc::new(MetricsMiddleware::new(registry)));
            if let Some(info) = registry.get(crate::metrics::constants::NODE_VERSIONS_PROTOCOL) {
                info.set_info(&[], self.options.protocol_version.as_str());
            }
        }
        let node_id: Arc<str> = self.options.node_id.as_str().into();
        let internal = self
            .options
            .internal_services
            .then(crate::internal::node_service);
        let services = internal
            .into_iter()
            .chain(select_services(self.services, &self.service_filter))
            .map(|svc| {
                Arc::new(prepare_with(
                    svc,
                    &node_id,
                    &middlewares,
                    user,
                    &self.options,
                ))
            })
            .collect::<Vec<_>>();
        warn_shared_names(&services);
        let registry = Registry::new(self.options.strategy.clone(), self.options.prefer_local);
        let balances = self.transporter.as_ref().is_some_and(|tx| tx.balances());
        if self.options.disable_balancer && !balances {
            tracing::warn!("the transporter cannot balance, so disable_balancer is ignored");
        }
        let instance_id: Arc<str> = crate::context::uid();
        let transit = self.transporter.map(|tx| {
            Transit::new(
                tx,
                self.serializer,
                &self.options.namespace,
                instance_id.clone(),
                self.options.protocol_version,
            )
        });
        let broker = ServiceBroker(Arc::new_cyclic(|broker| Inner {
            outgoing: crate::outgoing::Outgoing::new(broker, &middlewares),
            options: BrokerOptions {
                disable_balancer: self.options.disable_balancer && balances,
                ..self.options
            },
            node_id,
            registry,
            services: std::sync::Mutex::new(services),
            middlewares,
            user_middlewares: user,
            uid_generator: self.uid_generator,
            error_regenerator: self.error_regenerator,
            cacher: self.cacher,
            metrics,
            reporters: self.reporters,
            tracer,
            tracker,
            transit,
            instance_id,
            started: AtomicBool::new(false),
            starting: AtomicBool::new(false),
            stopping: AtomicBool::new(false),
            stops: watch::channel(0).0,
            start_turn: Default::default(),
            stop_turn: Default::default(),
            linked: AtomicBool::new(false),
            reporting: AtomicBool::new(false),
            stopped: watch::channel(false).0,
            fatal: Mutex::new(None),
        }));
        broker.run_created();
        broker
    }

    // Used by the facade to change single fields of options already set.

    #[doc(hidden)]
    pub fn options_mut(&mut self) -> &mut BrokerOptions {
        &mut self.options
    }

    #[doc(hidden)]
    pub fn tracing_mut(&mut self) -> &mut Option<Tracing> {
        &mut self.tracing
    }
}

fn warn_shared_names(services: &[Arc<Prepared>]) {
    let mut seen = std::collections::HashSet::new();
    for svc in services {
        if !seen.insert(&*svc.entry.name) {
            tracing::warn!(service = %svc.entry.name, "{SHARED_NAME}");
        }
    }
}

/// The services that `only_services` patterns keep; all of them with no patterns.
fn select_services(services: Vec<Service>, patterns: &[String]) -> Vec<Service> {
    let patterns: Vec<&str> = patterns
        .iter()
        .map(|p| p.trim())
        .filter(|p| !p.is_empty())
        .collect();
    if patterns.is_empty() {
        return services;
    }
    let named = |svc: &Service, pattern: &str| {
        matches(&svc.name, pattern) || matches(&svc.full_name(), pattern)
    };
    for pattern in &patterns {
        let pattern = pattern.strip_prefix('!').unwrap_or(pattern);
        if !services.iter().any(|svc| named(svc, pattern)) {
            tracing::warn!(pattern, "no service matches the pattern");
        }
    }
    let (left_out, kept): (Vec<&str>, Vec<&str>) =
        patterns.iter().copied().partition(|p| p.starts_with('!'));
    services
        .into_iter()
        .filter(|svc| {
            (kept.is_empty() || kept.iter().any(|p| named(svc, p)))
                && !left_out.iter().any(|p| named(svc, &p[1..]))
        })
        .collect()
}
