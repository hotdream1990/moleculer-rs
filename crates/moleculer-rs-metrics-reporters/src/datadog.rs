// Ported from moleculerjs/moleculer src/metrics/reporters/datadog.js

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use moleculer_rs_core::{
    BoxFuture, Error, Result, ServiceBroker,
    metrics::{MetricFilter, MetricRegistry, MetricsReporter},
};
use serde_json::{Value, json};

use crate::{
    common::{Naming, Ticker, label_text, naming_setters, ordered},
    http::post_json,
};

/// Sends the metrics to Datadog, as Moleculer's `Datadog` reporter: counters and gauges as
/// `gauge` series, histograms as `rate` series. Info metrics are not sent. Needs the
/// `datadog-tls` feature for `https://` URLs.
pub struct DatadogReporter {
    host: String,
    base_url: String,
    api_version: String,
    path: String,
    api_key: Option<String>,
    default_labels: Option<Vec<(String, String)>>,
    interval: Duration,
    filter: MetricFilter,
    naming: Naming,
    ticker: Ticker,
}

impl std::fmt::Debug for DatadogReporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatadogReporter")
            .field("host", &self.host)
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

impl Default for DatadogReporter {
    fn default() -> Self {
        Self {
            host: gethostname::gethostname().to_string_lossy().into_owned(),
            base_url: "https://api.datadoghq.com/api/".into(),
            api_version: "v1".into(),
            path: "/series".into(),
            api_key: std::env::var("DATADOG_API_KEY").ok(),
            default_labels: None,
            interval: Duration::from_secs(10),
            filter: MetricFilter::default(),
            naming: Naming::default(),
            ticker: Ticker::default(),
        }
    }
}

impl DatadogReporter {
    /// The reporter with Moleculer's defaults; the API key comes from `DATADOG_API_KEY`.
    pub fn new() -> Self {
        Self::default()
    }

    /// Host name sent with each series; the machine host name by default.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = host.into();
        self
    }

    /// Base URL of the API, ending with a slash.
    pub fn base_url(mut self, url: impl Into<String>) -> Self {
        self.base_url = url.into();
        self
    }

    /// API version, `v1` by default.
    pub fn api_version(mut self, version: impl Into<String>) -> Self {
        self.api_version = version.into();
        self
    }

    /// Path of the series endpoint, `/series` by default.
    pub fn path(mut self, path: impl Into<String>) -> Self {
        self.path = path.into();
        self
    }

    /// Datadog API key.
    pub fn api_key(mut self, key: impl Into<String>) -> Self {
        self.api_key = Some(key.into());
        self
    }

    /// Tags added to every series; the default is `namespace` and `nodeID`.
    pub fn default_labels(mut self, labels: Vec<(String, String)>) -> Self {
        self.default_labels = Some(labels);
        self
    }

    /// Time between two uploads; zero never uploads.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Which metrics to send.
    pub fn filter(mut self, filter: MetricFilter) -> Self {
        self.filter = filter;
        self
    }

    naming_setters!();
}

impl MetricsReporter for DatadogReporter {
    fn start(&self, registry: MetricRegistry, _broker: ServiceBroker) -> BoxFuture<Result<()>> {
        let Some(api_key) = self.api_key.clone().filter(|k| !k.is_empty()) else {
            return Box::pin(async {
                Err(Error::server(
                    "Datadog API key is missing. Set DATADOG_API_KEY environment variable.",
                ))
            });
        };
        let labels = self.default_labels.clone().unwrap_or_else(|| {
            vec![
                ("namespace".into(), registry.namespace().into()),
                ("nodeID".into(), registry.node_id().into()),
            ]
        });
        let flush = Flush {
            url: format!("{}{}{}", self.base_url, self.api_version, self.path),
            api_key,
            host: self.host.clone(),
            labels,
            filter: self.filter.clone(),
            naming: self.naming.clone(),
            registry,
        };
        self.ticker.start(self.interval, move || {
            let flush = flush.clone();
            async move { flush.run().await }
        });
        Box::pin(async { Ok(()) })
    }

    fn stop(&self) -> BoxFuture<Result<()>> {
        self.ticker.stop();
        Box::pin(async { Ok(()) })
    }
}

#[derive(Clone)]
struct Flush {
    url: String,
    api_key: String,
    host: String,
    labels: Vec<(String, String)>,
    filter: MetricFilter,
    naming: Naming,
    registry: MetricRegistry,
}

impl Flush {
    async fn run(&self) {
        let series = self.series();
        if series.is_empty() {
            return;
        }
        let body = json!({ "series": series }).to_string();
        match post_json(&self.url, &self.api_key, &body).await {
            Ok(status) if status < 300 => {
                tracing::debug!(status, "metrics are uploaded to Datadog")
            }
            Ok(status) => tracing::warn!(status, "Datadog rejected the metrics"),
            Err(err) => tracing::warn!(%err, "unable to upload metrics to Datadog server"),
        }
    }

    fn series(&self) -> Vec<Value> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_secs());
        let mut out = Vec::new();
        let list = self.registry.list(&self.filter);
        for metric in list.as_array().into_iter().flatten() {
            let raw = metric["name"].as_str().unwrap_or_default();
            if raw.starts_with("os.datetime") {
                continue;
            }
            for item in metric["values"].as_array().into_iter().flatten() {
                let tags = self.tags(metric, &item["labels"]);
                let mut add = |suffix: String, kind: &str, value: &Value| {
                    out.push(json!({
                        "metric": self.naming.metric(&format!("{raw}{suffix}")), "type": kind,
                        "points": [[now, value]], "tags": tags, "host": self.host,
                    }));
                };
                match metric["type"].as_str() {
                    Some("counter" | "gauge") => add(String::new(), "gauge", &item["value"]),
                    Some("histogram") => histogram(item, &mut add),
                    _ => {}
                }
            }
        }
        out
    }

    /// Default labels, then the item's; an item label replaces a default one in place.
    fn tags(&self, metric: &Value, item: &Value) -> Vec<String> {
        let mut all = self.labels.clone();
        for (key, value) in ordered(metric, item) {
            match all.iter_mut().find(|(k, _)| k == key) {
                Some(slot) => slot.1 = label_text(value),
                None => all.push((key.to_owned(), label_text(value))),
            }
        }
        let escape = |v: &str| v.replace('\\', "\\\\").replace('"', "\\\"");
        all.iter()
            .map(|(k, v)| format!("{}:{}", self.naming.label(k), escape(v)))
            .collect()
    }
}

/// Buckets, then the statistics, in the order of the JS reporter.
fn histogram(item: &Value, add: &mut impl FnMut(String, &str, &Value)) {
    if let Some(buckets) = item["buckets"].as_object() {
        for (le, count) in buckets {
            add(format!(".bucket_{le}"), "rate", count);
        }
        add(".bucket_inf".into(), "rate", &item["count"]);
    }
    if let Some(quantiles) = item["quantiles"].as_object() {
        for (key, value) in quantiles {
            add(format!(".q{key}"), "rate", value);
        }
        for key in ["sum", "count", "min", "mean", "variance", "stdDev", "max"] {
            add(format!(".{}", key.to_lowercase()), "rate", &item[key]);
        }
    }
}
