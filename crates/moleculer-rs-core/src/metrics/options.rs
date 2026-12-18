// Ported from moleculerjs/moleculer src/metrics/registry.js (default options)

use std::time::Duration;

use super::{DEFAULT_BUCKETS, DEFAULT_QUANTILES};

/// Settings of the metric registry, as the `metrics` option of a Moleculer broker.
#[derive(Debug, Clone)]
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
