// Ported from moleculerjs/moleculer src/service-broker.js (options and service creation)

use std::{
    sync::{Arc, atomic::AtomicBool},
    time::Duration,
};

use serde_json::Value;

use crate::{
    ActionDef, BrokerOptions, Bulkhead, Cacher, CircuitBreaker, EventDef, Middleware, RetryPolicy,
    Serializer, Service, ServiceBroker, Strategy, Tracer, Tracing, Transporter, Version,
    broker::{Inner, Prepared},
    cacher::CacherMiddleware,
    metrics::{MetricRegistry, MetricsMiddleware, MetricsReporter},
    middleware::Timeout,
    registry::{ActionEndpoint, EventEndpoint, Registry, ServiceEntry},
    tracer::TracingMiddleware,
    transit::Transit,
};

/// Builder of [`ServiceBroker`].
#[derive(Default)]
pub struct BrokerBuilder {
    options: BrokerOptions,
    services: Vec<Service>,
    middlewares: Vec<Arc<dyn Middleware>>,
    transporter: Option<Arc<dyn Transporter>>,
    cacher: Option<Arc<dyn Cacher>>,
    tracing: Option<Tracing>,
    serializer: Serializer,
    metrics: bool,
    reporters: Vec<Arc<dyn MetricsReporter>>,
}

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

    /// Sets the heartbeat interval. Default: 5 s.
    pub fn heartbeat_interval(mut self, interval: Duration) -> Self {
        self.options.heartbeat_interval = interval;
        self
    }

    /// Sets the heartbeat timeout. Default: 15 s.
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

    /// Adds a service, or a type made into one by `#[service]`.
    pub fn service(mut self, service: impl Into<Service>) -> Self {
        self.services.push(service.into());
        self
    }

    /// Adds a middleware.
    pub fn middleware(mut self, middleware: impl Middleware) -> Self {
        self.middlewares.push(Arc::new(middleware));
        self
    }

    /// Builds the broker. Middlewares wrap the handlers here, once.
    pub fn build(self) -> ServiceBroker {
        let mut middlewares = self.middlewares;
        if let Some(bulkhead) = self.options.bulkhead {
            middlewares.push(Arc::new(bulkhead));
        }
        if let Some(cacher) = &self.cacher {
            cacher.init(&self.options.namespace);
            middlewares.push(Arc::new(CacherMiddleware(cacher.clone())));
        }
        middlewares.push(Arc::new(Timeout(self.options.request_timeout)));
        let tracer = self.tracing.map(Tracer::new);
        if let Some(tracer) = &tracer {
            middlewares.push(Arc::new(TracingMiddleware(tracer.clone())));
        }
        let metrics = self
            .metrics
            .then(|| MetricRegistry::new(&self.options.namespace, &self.options.node_id));
        if let Some(registry) = &metrics {
            middlewares.push(Arc::new(MetricsMiddleware::new(registry)));
        }
        let node_id: Arc<str> = self.options.node_id.as_str().into();
        let services = std::iter::once(crate::internal::node_service())
            .chain(self.services)
            .map(|svc| prepare(svc, &node_id, &middlewares))
            .collect();
        let registry = Registry::new(self.options.strategy.clone(), self.options.prefer_local);
        let transit = self
            .transporter
            .map(|tx| Transit::new(tx, self.serializer, &self.options.namespace));
        ServiceBroker(Arc::new(Inner {
            options: self.options,
            node_id,
            registry,
            services,
            middlewares,
            cacher: self.cacher,
            metrics,
            reporters: self.reporters,
            tracer,
            transit,
            started: AtomicBool::new(false),
        }))
    }
}

fn prepare(svc: Service, node_id: &Arc<str>, middlewares: &[Arc<dyn Middleware>]) -> Prepared {
    let name: Arc<str> = svc.full_name().into();
    let group: Arc<str> = svc.name.as_str().into();
    let actions = svc
        .actions
        .into_iter()
        .map(|action| {
            let def = ActionDef {
                name: format!("{name}.{}", action.name).into(),
                service: name.clone(),
                timeout: action.timeout,
                cache: action.cache,
            };
            let handler = middlewares
                .iter()
                .fold(action.handler, |h, mw| mw.local_action(h, &def));
            Arc::new(ActionEndpoint {
                fallback: action.fallback,
                ..ActionEndpoint::new(node_id.clone(), true, def, handler)
            })
        })
        .collect();
    let events = svc
        .events
        .into_iter()
        .map(|event| {
            let def = EventDef {
                name: event.name.into(),
                group: event.group.map_or_else(|| group.clone(), Into::into),
                service: name.clone(),
            };
            let handler = middlewares
                .iter()
                .fold(event.handler, |h, mw| mw.local_event(h, &def));
            Arc::new(EventEndpoint {
                node_id: node_id.clone(),
                def,
                handler: Some(handler),
            })
        })
        .collect();
    Prepared {
        entry: ServiceEntry {
            name,
            raw_name: group,
            version: match svc.version {
                Some(Version::Number(v)) => v.into(),
                Some(Version::Name(v)) => v.into(),
                None => Value::Null,
            },
            node_id: node_id.clone(),
            local: true,
            actions,
            events,
        },
        started: svc.started,
        stopped: svc.stopped,
    }
}
