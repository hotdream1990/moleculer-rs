// Ported from moleculerjs/moleculer src/metrics/registry.js

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock, RwLock},
};

use super::{
    broker::BrokerMetrics,
    common::Common,
    core::CoreMetrics,
    metric::{Metric, MetricOptions, MetricSnapshot},
};

/// Holds all metrics of a broker. Cheap to clone.
#[derive(Clone)]
pub struct MetricRegistry(Arc<Shared>);

struct Shared {
    namespace: String,
    node_id: String,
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
    pub(crate) fn new(namespace: &str, node_id: &str) -> Self {
        let registry = Self(Arc::new(Shared {
            namespace: namespace.to_owned(),
            node_id: node_id.to_owned(),
            store: RwLock::default(),
            core: OnceLock::new(),
            broker: OnceLock::new(),
            common: OnceLock::new(),
        }));
        registry.core();
        registry.broker();
        registry.common();
        registry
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
        let metric = Arc::new(Metric::new(opts));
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

    /// Current state of all metrics, in registration order. Process and OS values are read first.
    pub fn snapshot(&self) -> Vec<MetricSnapshot> {
        self.common().collect();
        let store = self.0.store.read().unwrap_or_else(|e| e.into_inner());
        store.order.iter().map(|m| m.snapshot()).collect()
    }
}
