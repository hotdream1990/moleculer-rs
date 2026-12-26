// Ported from moleculerjs/moleculer src/metrics/registry.js

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock, RwLock},
};

use super::{
    MetricsOptions,
    broker::BrokerMetrics,
    common::Common,
    core::CoreMetrics,
    metric::{Metric, MetricOptions, MetricSnapshot},
};

/// Holds all metrics of a broker. Cheap to clone.
#[derive(Clone)]
pub struct MetricRegistry(Arc<Shared>);

impl std::fmt::Debug for MetricRegistry {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MetricRegistry")
            .field("namespace", &self.0.namespace)
            .field("node_id", &self.0.node_id)
            .finish_non_exhaustive()
    }
}

struct Shared {
    namespace: String,
    node_id: String,
    options: MetricsOptions,
    store: RwLock<Store>,
    core: OnceLock<CoreMetrics>,
    broker: OnceLock<BrokerMetrics>,
    common: OnceLock<Common>,
}

#[derive(Default)]
struct Store {
    order: Vec<Arc<Metric>>,
    by_name: HashMap<String, usize>,
}

impl MetricRegistry {
    /// A registry with other settings than Moleculer's defaults.
    pub fn with_options(namespace: &str, node_id: &str, options: MetricsOptions) -> Self {
        let registry = Self(Arc::new(Shared {
            namespace: namespace.to_owned(),
            node_id: node_id.to_owned(),
            options,
            store: RwLock::default(),
            core: OnceLock::new(),
            broker: OnceLock::new(),
            common: OnceLock::new(),
        }));
        registry.core();
        registry.broker();
        if registry.0.options.collect_process_metrics {
            registry.common();
        }
        registry
    }

    /// The settings of the registry.
    pub fn options(&self) -> &MetricsOptions {
        &self.0.options
    }

    /// Metrics updated on hot paths, registered on first use.
    pub(crate) fn core(&self) -> &CoreMetrics {
        self.0.core.get_or_init(|| CoreMetrics::new(self))
    }

    /// Broker and registry metrics.
    pub(crate) fn broker(&self) -> &BrokerMetrics {
        self.0.broker.get_or_init(|| BrokerMetrics::new(self))
    }

    fn common(&self) -> &Common {
        self.0.common.get_or_init(|| Common::new(self))
    }

    /// Namespace of the broker.
    pub fn namespace(&self) -> &str {
        &self.0.namespace
    }

    /// Node ID of the broker.
    pub fn node_id(&self) -> &str {
        &self.0.node_id
    }

    /// Registers a metric. An existing metric of the same name is kept and returned.
    pub fn register(&self, opts: MetricOptions) -> Arc<Metric> {
        let mut store = self.0.store.write().unwrap_or_else(|e| e.into_inner());
        if let Some(&idx) = store.by_name.get(&opts.name) {
            return store.order[idx].clone();
        }
        let metric = Arc::new(Metric::new(opts, &self.0.options));
        let idx = store.order.len();
        store.by_name.insert(metric.name().to_owned(), idx);
        store.order.push(metric.clone());
        metric
    }

    /// Looks a metric up by name.
    pub fn get(&self, name: &str) -> Option<Arc<Metric>> {
        let store = self.0.store.read().unwrap_or_else(|e| e.into_inner());
        store.by_name.get(name).map(|&i| store.order[i].clone())
    }

    /// Adds to a counter or gauge; unknown metrics are ignored.
    pub fn increment(&self, name: &str, labels: &[(&str, &str)], delta: f64) {
        if let Some(metric) = self.get(name) {
            metric.increment(labels, delta);
        }
    }

    /// Subtracts from a gauge; unknown metrics are ignored.
    pub fn decrement(&self, name: &str, labels: &[(&str, &str)], delta: f64) {
        self.increment(name, labels, -delta);
    }

    /// Sets a gauge; unknown metrics are ignored.
    pub fn set(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        if let Some(metric) = self.get(name) {
            metric.set(labels, value);
        }
    }

    /// Records a histogram observation; unknown metrics are ignored.
    pub fn observe(&self, name: &str, labels: &[(&str, &str)], value: f64) {
        if let Some(metric) = self.get(name) {
            metric.observe(labels, value);
        }
    }

    /// Back to the start: the series of a metric with these labels; unknown metrics are ignored.
    pub fn reset(&self, name: &str, labels: &[(&str, &str)]) {
        if let Some(metric) = self.get(name) {
            metric.reset(labels);
        }
    }

    /// Back to the start: all series of a metric; unknown metrics are ignored.
    pub fn reset_all(&self, name: &str) {
        if let Some(metric) = self.get(name) {
            metric.reset_all();
        }
    }

    /// Current state of all metrics, in registration order. Process and OS values are read
    /// first, unless they were read less than `collect_interval` ago.
    pub fn snapshot(&self) -> Vec<MetricSnapshot> {
        if let Some(common) = self.0.common.get() {
            common.collect(self.0.options.collect_interval);
        }
        let store = self.0.store.read().unwrap_or_else(|e| e.into_inner());
        store.order.iter().map(|m| m.snapshot()).collect()
    }
}
