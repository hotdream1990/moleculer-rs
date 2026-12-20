// Ported from moleculerjs/moleculer src/metrics/registry.js (default options)

use std::time::Duration;

use super::{DEFAULT_BUCKETS, DEFAULT_QUANTILES};

/// Settings of the metric registry, as the `metrics` option of a Moleculer broker.
///
/// `#[non_exhaustive]`: build it with `MetricsOptions::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct MetricsOptions {
    /// Registers and updates the process and OS metrics (`collectProcessMetrics`). The process
    /// arguments, user name and home directory are left out, unlike in Moleculer.
    pub collect_process_metrics: bool,
    /// How old the process and OS values may get before a read refreshes them
    /// (`collectInterval`, 5 s in Moleculer). Zero refreshes them on every read.
    pub collect_interval: Duration,
    /// Buckets of the histograms that ask for the default ones (`defaultBuckets`).
    pub default_buckets: Vec<f64>,
    /// Quantiles of the histograms that ask for the default ones (`defaultQuantiles`).
    pub default_quantiles: Vec<f64>,
    /// How long quantile samples count (`defaultMaxAgeSeconds`).
    pub default_max_age: Duration,
}

impl Default for MetricsOptions {
    fn default() -> Self {
        Self {
            collect_process_metrics: true,
            collect_interval: Duration::from_secs(5),
            default_buckets: DEFAULT_BUCKETS.to_vec(),
            default_quantiles: DEFAULT_QUANTILES.to_vec(),
            default_max_age: Duration::from_secs(60),
        }
    }
}

impl MetricsOptions {
    /// Registers and updates the process and OS metrics. Default: `true`.
    pub fn collect_process_metrics(mut self, collect_process_metrics: bool) -> Self {
        self.collect_process_metrics = collect_process_metrics;
        self
    }

    /// Sets how old the process and OS values may get before a read refreshes them; zero
    /// refreshes them on every read. Default: 5 s.
    pub fn collect_interval(mut self, collect_interval: Duration) -> Self {
        self.collect_interval = collect_interval;
        self
    }

    /// Sets the buckets of the histograms that ask for the default ones. Default:
    /// [`DEFAULT_BUCKETS`].
    pub fn default_buckets(mut self, buckets: impl IntoIterator<Item = f64>) -> Self {
        self.default_buckets = buckets.into_iter().collect();
        self
    }

    /// Sets the quantiles of the histograms that ask for the default ones. Default:
    /// [`DEFAULT_QUANTILES`].
    pub fn default_quantiles(mut self, quantiles: impl IntoIterator<Item = f64>) -> Self {
        self.default_quantiles = quantiles.into_iter().collect();
        self
    }

    /// Sets how long quantile samples count. Default: 60 s.
    pub fn default_max_age(mut self, default_max_age: Duration) -> Self {
        self.default_max_age = default_max_age;
        self
    }
}
