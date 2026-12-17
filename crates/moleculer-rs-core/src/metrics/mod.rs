//! Metrics: a registry of counters, gauges, histograms and info values, plus reporters.
//!
//! Enable with [`BrokerBuilder::metrics`](crate::BrokerBuilder::metrics) and read or extend
//! through [`ServiceBroker::metrics`](crate::ServiceBroker::metrics).

mod broker;
mod cacher;
mod common;
pub mod constants;
mod core;
mod event_reporter;
mod handles;
mod label;
mod list;
mod metric;
mod middleware;
mod options;
mod rate;
mod registry;
mod series;

pub use cacher::{CacherMetrics, CacherTimer};
pub use event_reporter::EventReporter;
pub use label::LabelValue;
pub use list::MetricFilter;
pub use metric::{
    DEFAULT_BUCKETS, DEFAULT_QUANTILES, Metric, MetricKind, MetricOptions, MetricSnapshot,
    SeriesSnapshot, exponential_buckets, linear_buckets,
};
pub(crate) use middleware::MetricsMiddleware;
pub use options::MetricsOptions;
pub use registry::MetricRegistry;
pub use series::{HistogramSnapshot, Quantiles, Series, SeriesValue};

use crate::{BoxFuture, Result, ServiceBroker};

/// Exports metrics, e.g. over HTTP. Add one with
/// [`BrokerBuilder::metrics_reporter`](crate::BrokerBuilder::metrics_reporter).
pub trait MetricsReporter: Send + Sync + 'static {
    /// Called when the broker starts.
    fn start(&self, registry: MetricRegistry, broker: ServiceBroker) -> BoxFuture<Result<()>>;

    /// Called when the broker stops.
    fn stop(&self) -> BoxFuture<Result<()>>;
}
