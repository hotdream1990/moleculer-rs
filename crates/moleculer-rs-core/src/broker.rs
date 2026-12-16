// Ported from moleculerjs/moleculer src/service-broker.js

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use futures_util::future::{join_all, try_join_all};

use crate::{
    BrokerBuilder, Bulkhead, Cacher, CircuitBreaker, Error, Hook, Middleware, Result, RetryPolicy,
    Strategy, Tracer,
    metrics::{MetricRegistry, MetricsReporter},
    registry::{Registry, ServiceEntry},
    transit::Transit,
};

const SERVICE_POLL: Duration = Duration::from_millis(100);

/// Broker settings.
#[derive(Debug, Clone)]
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
            strategy: Strategy::default(),
            heartbeat_interval: Duration::from_secs(5),
            heartbeat_timeout: Duration::from_secs(15),
            retry_policy: None,
            circuit_breaker: None,
            bulkhead: None,
        }
    }
}

/// A service ready to publish, with its lifecycle hooks.
pub(crate) struct Prepared {
    pub entry: ServiceEntry,
    pub started: Option<Hook>,
    pub stopped: Option<Hook>,
}

pub(crate) struct Inner {
    pub options: BrokerOptions,
    pub node_id: Arc<str>,
    pub registry: Registry,
    pub services: Vec<Prepared>,
    pub middlewares: Vec<Arc<dyn Middleware>>,
    pub cacher: Option<Arc<dyn Cacher>>,
    pub metrics: Option<MetricRegistry>,
    pub reporters: Vec<Arc<dyn MetricsReporter>>,
    pub tracer: Option<Tracer>,
    pub transit: Option<Transit>,
    pub started: AtomicBool,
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

    pub(crate) fn tracer(&self) -> Option<&Tracer> {
        self.0.tracer.as_ref()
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

    pub(crate) fn is_started(&self) -> bool {
        self.0.started.load(Ordering::Acquire)
    }

    /// Connects the transporter, runs the `started` hooks, then publishes the services.
    pub async fn start(&self) -> Result<()> {
        tracing::info!(node_id = self.node_id(), "starting broker");
        if let Some(registry) = self.metrics() {
            try_join_all(self.0.reporters.iter().map(|r| r.start(registry.clone()))).await?;
        }
        if let Some(tracer) = self.tracer() {
            tracer.init(self);
        }
        if let Some(transit) = self.transit() {
            transit.connect(self).await?;
        }
        let hooks = self.0.services.iter().filter_map(|s| s.started.as_ref());
        try_join_all(hooks.map(|hook| hook(self.clone()))).await?;
        for svc in &self.0.services {
            self.0.registry.register(svc.entry.clone());
        }
        self.0.started.store(true, Ordering::Release);
        if let Some(transit) = self.transit() {
            transit.services_changed();
            self.send_info(None).await?;
        }
        tracing::info!(services = self.0.services.len(), "broker started");
        Ok(())
    }

    /// Unpublishes the services, runs the `stopped` hooks, then disconnects.
    pub async fn stop(&self) -> Result<()> {
        self.0.started.store(false, Ordering::Release);
        for svc in &self.0.services {
            self.0
                .registry
                .unregister(&svc.entry.node_id, &svc.entry.name);
        }
        if let Some(transit) = self.transit() {
            transit.services_changed();
            self.send_info(None).await?;
        }
        let hooks = self.0.services.iter().filter_map(|s| s.stopped.as_ref());
        let results = join_all(hooks.map(|hook| hook(self.clone()))).await;
        if let Some(transit) = self.transit() {
            transit.disconnect(self).await?;
        }
        let reporters = join_all(self.0.reporters.iter().map(|r| r.stop())).await;
        if let Some(tracer) = self.tracer() {
            tracer.stop();
        }
        tracing::info!("broker stopped");
        results.into_iter().chain(reporters).collect()
    }

    /// Waits until every service (full name) is published by some node.
    pub async fn wait_for_services(&self, services: &[&str], timeout: Duration) -> Result<()> {
        let deadline = tokio::time::Instant::now() + timeout;
        while !services.iter().all(|s| self.0.registry.has_service(s)) {
            if tokio::time::Instant::now() >= deadline {
                let message = format!("Services waiting is timed out: {}", services.join(", "));
                return Err(Error::server(message).with_kind("WAITFOR_SERVICES"));
            }
            tokio::time::sleep(SERVICE_POLL).await;
        }
        Ok(())
    }

    /// Starts, waits for Ctrl+C or SIGTERM, then stops.
    pub async fn run(&self) -> Result<()> {
        self.start().await?;
        shutdown_signal().await;
        self.stop().await
    }
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        if let Ok(mut term) = signal(SignalKind::terminate()) {
            tokio::select! {
                _ = tokio::signal::ctrl_c() => {}
                _ = term.recv() => {}
            }
            return;
        }
    }
    let _ = tokio::signal::ctrl_c().await;
}
