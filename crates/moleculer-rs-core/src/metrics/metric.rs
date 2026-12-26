// Ported from moleculerjs/moleculer src/metrics/types/base.js

use std::{
    collections::BTreeMap,
    sync::{Arc, OnceLock, RwLock},
    time::Duration,
};

use super::{
    MetricsOptions,
    label::LabelValue,
    series::{Series, SeriesValue},
};

/// Buckets of histograms that ask for the default ones, in milliseconds.
pub const DEFAULT_BUCKETS: [f64; 12] = [
    1.0, 5.0, 10.0, 25.0, 50.0, 100.0, 250.0, 500.0, 1000.0, 2500.0, 5000.0, 10000.0,
];
/// Quantiles of histograms that ask for the default ones.
pub const DEFAULT_QUANTILES: [f64; 5] = [0.5, 0.9, 0.95, 0.99, 0.999];

/// Most label sets one metric keeps. Label values can come from other nodes (a caller, an event
/// name), so past this the new ones are counted in one series whose labels are all `other`.
const MAX_SERIES: usize = 1_000;
const OVERFLOW_LABEL: &str = "other";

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
///
/// `#[non_exhaustive]`: build it with [`MetricOptions::new`] and the setters, or assign a public
/// field on a value. A struct literal does not compile outside this crate.
#[derive(Debug, Clone)]
#[non_exhaustive]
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
    /// Histogram quantiles over the max age window; none when empty.
    pub quantiles: Vec<f64>,
    /// Takes the registry's default buckets (`buckets: true` in Moleculer) when `buckets` is empty.
    pub default_buckets: bool,
    /// Takes the registry's default quantiles (`quantiles: true` in Moleculer) when `quantiles`
    /// is empty.
    pub default_quantiles: bool,
    /// How long quantile samples count (`maxAgeSeconds`); the registry's default when `None`.
    pub max_age: Option<Duration>,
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
            default_buckets: false,
            default_quantiles: false,
            max_age: None,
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

    /// Uses the buckets set in [`MetricsOptions`](super::MetricsOptions) (`buckets: true`).
    pub fn default_buckets(mut self) -> Self {
        self.default_buckets = true;
        self
    }

    /// Uses the quantiles set in [`MetricsOptions`](super::MetricsOptions) (`quantiles: true`).
    pub fn default_quantiles(mut self) -> Self {
        self.default_quantiles = true;
        self
    }

    /// Buckets `start`, `start + width`, ... (`linearBuckets`).
    pub fn linear_buckets(self, start: f64, width: f64, count: usize) -> Self {
        self.buckets(&linear_buckets(start, width, count))
    }

    /// Buckets `start`, `start * factor`, ... (`exponentialBuckets`).
    pub fn exponential_buckets(self, start: f64, factor: f64, count: usize) -> Self {
        self.buckets(&exponential_buckets(start, factor, count))
    }

    /// How long quantile samples count; Moleculer's `maxAgeSeconds`.
    pub fn max_age(mut self, max_age: Duration) -> Self {
        self.max_age = Some(max_age);
        self
    }
}

/// `count` bucket bounds `start + i * width`.
pub fn linear_buckets(start: f64, width: f64, count: usize) -> Vec<f64> {
    (0..count).map(|i| start + i as f64 * width).collect()
}

/// `count` bucket bounds `start * factor^i`.
pub fn exponential_buckets(start: f64, factor: f64, count: usize) -> Vec<f64> {
    (0..count).map(|i| start * factor.powi(i as i32)).collect()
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
    max_age: Duration,
    rate: bool,
    series: RwLock<BTreeMap<String, Arc<Series>>>,
    /// The series that takes the label sets past `MAX_SERIES`.
    overflow: OnceLock<Arc<Series>>,
}

impl std::fmt::Debug for Metric {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Metric")
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("label_names", &self.label_names)
            .finish_non_exhaustive()
    }
}

/// Point-in-time state of a [`Metric`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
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
    pub series: Vec<SeriesSnapshot>,
}

/// Point-in-time state of one label set of a [`Metric`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct SeriesSnapshot {
    /// The label values as Moleculer joins them, e.g. `"s"|"s.a"|"local"|`.
    pub key: String,
    /// Label names and values.
    pub labels: Vec<(String, LabelValue<'static>)>,
    /// The value.
    pub value: SeriesValue,
    /// Change per minute; `None` when the metric has no rate.
    pub rate: Option<f64>,
}

impl Metric {
    pub(super) fn new(opts: MetricOptions, defaults: &MetricsOptions) -> Self {
        let mut buckets = match (opts.buckets.is_empty(), opts.default_buckets) {
            (true, true) => defaults.default_buckets.clone(),
            _ => opts.buckets,
        };
        let mut quantiles = match (opts.quantiles.is_empty(), opts.default_quantiles) {
            (true, true) => defaults.default_quantiles.clone(),
            _ => opts.quantiles,
        };
        // `+Inf` is added by whoever renders the buckets
        buckets.retain(|bound| bound.is_finite());
        buckets.sort_by(f64::total_cmp);
        quantiles.sort_by(f64::total_cmp);
        Self {
            name: opts.name,
            kind: opts.kind,
            description: opts.description,
            unit: opts.unit,
            label_names: opts.label_names,
            buckets: buckets.into(),
            quantiles: quantiles.into(),
            max_age: opts.max_age.unwrap_or(defaults.default_max_age),
            rate: opts.rate,
            series: RwLock::default(),
            overflow: OnceLock::new(),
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
    /// ignored. A metric keeps at most 1,000 label sets: the later ones share one series whose
    /// labels are all `other`. Keep the handle to skip the lookup on hot paths. The values are
    /// strings; use [`series_with`](Self::series_with) for numbers, booleans and `null`.
    pub fn series(&self, labels: &[(&str, &str)]) -> Arc<Series> {
        self.locate(|name| {
            let (_, v) = labels.iter().find(|(n, _)| *n == name)?;
            Some(LabelValue::from(*v))
        })
    }

    /// Like [`series`](Self::series) with typed label values, as Moleculer takes them: a request
    /// counter keeps its `caller` as `null` and its `level` as a number.
    pub fn series_with(&self, labels: &[(&str, LabelValue<'_>)]) -> Arc<Series> {
        self.locate(|name| {
            let (_, v) = labels.iter().find(|(n, _)| *n == name)?;
            Some(v.clone())
        })
    }

    fn locate<'a>(&self, find: impl Fn(&str) -> Option<LabelValue<'a>>) -> Arc<Series> {
        let key = self.key(&find);
        if let Some(series) = read(&self.series).get(&key) {
            return series.clone();
        }
        if let Some(other) = self.overflow.get() {
            return other.clone();
        }
        let mut map = self.series.write().unwrap_or_else(|e| e.into_inner());
        if let Some(series) = map.get(&key) {
            return series.clone();
        }
        if map.len() >= MAX_SERIES {
            return self
                .overflow
                .get_or_init(|| {
                    tracing::warn!(
                        "metric {} has {MAX_SERIES} label sets; new ones count as {OVERFLOW_LABEL:?}",
                        self.name
                    );
                    let other = |_: &str| Some(LabelValue::from(OVERFLOW_LABEL));
                    let labels = self
                        .label_names
                        .iter()
                        .map(|n| (n.clone(), LabelValue::from(OVERFLOW_LABEL)))
                        .collect();
                    let series = Arc::new(self.new_series(labels));
                    map.entry(self.key(&other)).or_insert(series).clone()
                })
                .clone();
        }
        let labels = self
            .label_names
            .iter()
            .filter_map(|name| Some((name.clone(), find(name)?.into_owned())))
            .collect();
        let created = Arc::new(self.new_series(labels));
        map.insert(key, created.clone());
        created
    }

    fn new_series(&self, labels: Vec<(String, LabelValue<'static>)>) -> Series {
        match self.kind {
            MetricKind::Counter | MetricKind::Gauge => Series::value(labels, self.rate),
            MetricKind::Info => Series::info(labels),
            MetricKind::Histogram => Series::histogram(
                labels,
                self.buckets.clone(),
                self.quantiles.clone(),
                self.max_age,
                self.rate,
            ),
        }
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
        let key = self.key(&|name: &str| {
            let (_, v) = labels.iter().find(|(n, _)| *n == name)?;
            Some(LabelValue::from(*v))
        });
        match read(&self.series).get(&key)?.snapshot() {
            SeriesValue::Value(v) => Some(v),
            _ => None,
        }
    }

    /// Back to the start: the series of these labels, if it has been used.
    pub fn reset(&self, labels: &[(&str, &str)]) {
        let key = self.key(&|name: &str| {
            let (_, v) = labels.iter().find(|(n, _)| *n == name)?;
            Some(LabelValue::from(*v))
        });
        if let Some(series) = read(&self.series).get(&key) {
            series.reset();
        }
    }

    /// Back to the start: all series.
    pub fn reset_all(&self) {
        read(&self.series).values().for_each(|s| s.reset());
    }

    /// Series key as Moleculer hashes it: label values in declaration order, strings quoted,
    /// missing ones and `null` empty, joined with `|`.
    fn key<'a>(&self, find: &impl Fn(&str) -> Option<LabelValue<'a>>) -> String {
        let mut key = String::new();
        for (i, name) in self.label_names.iter().enumerate() {
            if i > 0 {
                key.push('|');
            }
            if let Some(value) = find(name) {
                value.hash_into(&mut key);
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
                .iter()
                .map(|(key, s)| SeriesSnapshot {
                    key: key.clone(),
                    labels: s.labels().to_vec(),
                    value: s.snapshot(),
                    rate: s.rate(),
                })
                .collect(),
        }
    }
}

fn read<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(|e| e.into_inner())
}
