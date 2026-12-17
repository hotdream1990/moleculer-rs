// Ported from moleculerjs/moleculer src/metrics/types/base.js

use std::{
    collections::BTreeMap,
    sync::{Arc, RwLock},
};

use super::series::{Series, SeriesValue};

/// Buckets of histograms that ask for the default ones, in milliseconds.
pub const DEFAULT_BUCKETS: [f64; 12] = [
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0,
];
/// Quantiles of histograms that ask for the default ones.
pub const DEFAULT_QUANTILES: [f64; 5] = [0.5, 0.9, 0.95, 0.99, 0.999];

/// Metric type.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricKind {
    /// Value that only grows.
    Counter,
    /// Value that goes up and down.
    Gauge,
    /// Distribution of observations.
    Histogram,
    /// Text value.
    Info,
}

impl MetricKind {
    /// Type name as used by Moleculer, e.g. `counter`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Counter => "counter",
            Self::Gauge => "gauge",
            Self::Histogram => "histogram",
            Self::Info => "info",
        }
    }
}

/// Definition of a metric, see [`MetricRegistry::register`](super::MetricRegistry::register).
#[derive(Debug, Clone)]
pub struct MetricOptions {
    /// Metric name, e.g. `app.orders.total`.
    pub name: String,
    /// Metric type.
    pub kind: MetricKind,
    /// Help text.
    pub description: String,
    /// Unit, shown when there is no description.
    pub unit: Option<String>,
    /// Allowed label names.
    pub label_names: Vec<String>,
    /// Histogram bucket bounds; none when empty.
    pub buckets: Vec<f64>,
    /// Histogram quantiles over the last minute; none when empty.
    pub quantiles: Vec<f64>,
    /// Also report the change per minute (`rate: true` in Moleculer).
    pub rate: bool,
}

impl MetricOptions {
    /// Starts a definition.
    pub fn new(name: impl Into<String>, kind: MetricKind) -> Self {
        Self {
            name: name.into(),
            kind,
            description: String::new(),
            unit: None,
            label_names: Vec::new(),
            buckets: Vec::new(),
            quantiles: Vec::new(),
            rate: false,
        }
    }

    /// Reports the change per minute too.
    pub fn rate(mut self) -> Self {
        self.rate = true;
        self
    }

    /// Sets the help text.
    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = description.into();
        self
    }

    /// Sets the unit.
    pub fn unit(mut self, unit: impl Into<String>) -> Self {
        self.unit = Some(unit.into());
        self
    }

    /// Sets the label names.
    pub fn labels(mut self, names: &[&str]) -> Self {
        self.label_names = names.iter().map(ToString::to_string).collect();
        self
    }

    /// Sets the histogram buckets, e.g. [`DEFAULT_BUCKETS`].
    pub fn buckets(mut self, bounds: &[f64]) -> Self {
        self.buckets = bounds.to_vec();
        self.buckets.sort_by(f64::total_cmp);
        self
    }

    /// Sets the histogram quantiles, e.g. [`DEFAULT_QUANTILES`].
    pub fn quantiles(mut self, quantiles: &[f64]) -> Self {
        self.quantiles = quantiles.to_vec();
        self.quantiles.sort_by(f64::total_cmp);
        self
    }
}

/// A registered metric with one [`Series`] per label set.
pub struct Metric {
    name: String,
    kind: MetricKind,
    description: String,
    unit: Option<String>,
    label_names: Vec<String>,
    buckets: Arc<[f64]>,
    quantiles: Arc<[f64]>,
    rate: bool,
    series: RwLock<BTreeMap<String, Arc<Series>>>,
}

/// Point-in-time state of a [`Metric`].
#[derive(Debug, Clone, PartialEq)]
pub struct MetricSnapshot {
    /// Metric name.
    pub name: String,
    /// Metric type.
    pub kind: MetricKind,
    /// Help text.
    pub description: String,
    /// Unit.
    pub unit: Option<String>,
    /// Label names, in order.
    pub label_names: Vec<String>,
    /// Value per label set.
    pub series: Vec<(Vec<(String, String)>, SeriesValue)>,
    /// Change per minute of each entry of `series`; `None` when off or zero.
    pub rates: Vec<Option<f64>>,
}

impl Metric {
    pub(super) fn new(opts: MetricOptions) -> Self {
        Self {
            name: opts.name,
            kind: opts.kind,
            description: opts.description,
            unit: opts.unit,
            label_names: opts.label_names,
            buckets: opts.buckets.into(),
            quantiles: opts.quantiles.into(),
            rate: opts.rate,
            series: RwLock::default(),
        }
    }

    /// Metric name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Metric type.
    pub fn kind(&self) -> MetricKind {
        self.kind
    }

    /// Values of one label set, created on first use. Labels not declared on the metric are
    /// ignored. Keep the handle to skip the lookup on hot paths.
    pub fn series(&self, labels: &[(&str, &str)]) -> Arc<Series> {
        let key = self.key(labels);
        if let Some(series) = read(&self.series).get(&key) {
            return series.clone();
        }
        let labels = self
            .label_names
            .iter()
            .filter_map(|name| {
                let (_, v) = labels.iter().find(|(n, _)| n == name)?;
                Some((name.clone(), (*v).to_owned()))
            })
            .collect();
        let created = Arc::new(match self.kind {
            MetricKind::Counter | MetricKind::Gauge => Series::value(labels, self.rate),
            MetricKind::Info => Series::info(labels),
            MetricKind::Histogram => Series::histogram(
                labels,
                self.buckets.clone(),
                self.quantiles.clone(),
                self.rate,
            ),
        });
        let mut map = self.series.write().unwrap_or_else(|e| e.into_inner());
        map.entry(key).or_insert(created).clone()
    }

    /// Adds to a counter or gauge.
    pub fn increment(&self, labels: &[(&str, &str)], delta: f64) {
        self.series(labels).add(delta);
    }

    /// Subtracts from a gauge.
    pub fn decrement(&self, labels: &[(&str, &str)], delta: f64) {
        self.series(labels).add(-delta);
    }

    /// Sets a gauge.
    pub fn set(&self, labels: &[(&str, &str)], value: f64) {
        self.series(labels).set(value);
    }

    /// Sets an info metric.
    pub fn set_info(&self, labels: &[(&str, &str)], value: impl Into<String>) {
        self.series(labels).set_info(value);
    }

    /// Records a histogram observation.
    pub fn observe(&self, labels: &[(&str, &str)], value: f64) {
        self.series(labels).observe(value);
    }

    /// Current counter or gauge value of a label set, if it has been used.
    pub fn value(&self, labels: &[(&str, &str)]) -> Option<f64> {
        let key = self.key(labels);
        match read(&self.series).get(&key)?.snapshot() {
            SeriesValue::Value(v) => Some(v),
            _ => None,
        }
    }

    /// Series key: label values in declaration order, missing ones empty.
    fn key(&self, labels: &[(&str, &str)]) -> String {
        let mut key = String::new();
        for (i, name) in self.label_names.iter().enumerate() {
            if i > 0 {
                key.push('\u{1f}');
            }
            if let Some((_, v)) = labels.iter().find(|(n, _)| n == name) {
                key.push_str(v);
            }
        }
        key
    }

    /// Current state of all label sets.
    pub fn snapshot(&self) -> MetricSnapshot {
        let series = read(&self.series);
        MetricSnapshot {
            name: self.name.clone(),
            kind: self.kind,
            description: self.description.clone(),
            unit: self.unit.clone(),
            label_names: self.label_names.clone(),
            series: series
                .values()
                .map(|s| (s.labels().to_vec(), s.snapshot()))
                .collect(),
            rates: series.values().map(|s| s.rate()).collect(),
        }
    }
}

fn read<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}
