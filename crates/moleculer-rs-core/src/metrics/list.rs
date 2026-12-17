// Ported from moleculerjs/moleculer src/metrics/registry.js (list) and types/*.js (toObject)

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

use super::{MetricRegistry, MetricSnapshot, SeriesValue};
use crate::pattern::matches;

/// Which metrics to list, as the `$node.metrics` params. Empty lists keep everything.
#[derive(Debug, Default, Clone)]
pub struct MetricFilter {
    /// Metric types, e.g. `counter`.
    pub types: Vec<String>,
    /// Name patterns to keep, e.g. `moleculer.request.*`.
    pub includes: Vec<String>,
    /// Name patterns to drop.
    pub excludes: Vec<String>,
}

impl MetricFilter {
    /// Reads `types`, `includes` and `excludes`, each a string or a list of strings.
    pub fn from_params(params: &Value) -> Self {
        let list = |key: &str| match &params[key] {
            Value::String(s) => vec![s.clone()],
            Value::Array(items) => items
                .iter()
                .filter_map(Value::as_str)
                .map(Into::into)
                .collect(),
            _ => Vec::new(),
        };
        Self {
            types: list("types"),
            includes: list("includes"),
            excludes: list("excludes"),
        }
    }

    /// Whether a metric name passes `includes` and `excludes`, as Moleculer reporters check it.
    pub fn matches_name(&self, name: &str) -> bool {
        (self.includes.is_empty() || self.includes.iter().any(|p| matches(name, p)))
            && !self.excludes.iter().any(|p| matches(name, p))
    }

    fn keeps(&self, m: &MetricSnapshot) -> bool {
        (self.types.is_empty() || self.types.iter().any(|t| t == m.kind.as_str()))
            && self.matches_name(&m.name)
    }
}

impl MetricRegistry {
    /// The metrics as Moleculer's `registry.list()`: the answer of `$node.metrics` and the
    /// payload of the `$metrics.snapshot` event.
    pub fn list(&self, filter: &MetricFilter) -> Value {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_or(0, |d| d.as_millis() as u64);
        let snapshots = self.snapshot();
        let kept = snapshots.iter().filter(|m| filter.keeps(m));
        Value::Array(kept.map(|m| to_object(m, now)).collect())
    }
}

/// A metric as Moleculer's `toObject()`.
fn to_object(m: &MetricSnapshot, now: u64) -> Value {
    let values = m
        .series
        .iter()
        .zip(&m.rates)
        .map(|((labels, value), rate)| {
            let label = |name: &String| {
                labels
                    .iter()
                    .find(|(n, _)| n == name)
                    .map(|(_, v)| v.as_str())
            };
            let key: Vec<&str> = m
                .label_names
                .iter()
                .map(|n| label(n).unwrap_or(""))
                .collect();
            let labels: Map<String, Value> = labels
                .iter()
                .map(|(n, v)| (n.clone(), v.as_str().into()))
                .collect();
            let mut item = json!({ "key": key.join("|"), "labels": labels, "timestamp": now });
            match value {
                SeriesValue::Value(v) => item["value"] = (*v).into(),
                SeriesValue::Info(text) => item["value"] = text.as_str().into(),
                SeriesValue::Histogram(h) => {
                    item["count"] = h.count.into();
                    item["sum"] = h.sum.into();
                    if !h.buckets.is_empty() {
                        let buckets = h
                            .buckets
                            .iter()
                            .map(|(le, n)| (le.to_string(), Value::from(*n)));
                        item["buckets"] = Value::Object(buckets.collect());
                    }
                    if let Some(q) = &h.quantiles {
                        let stats = [("min", q.min), ("mean", q.mean), ("variance", q.variance)];
                        let more = [("stdDev", q.std_dev), ("max", q.max)];
                        for (name, value) in stats.into_iter().chain(more) {
                            item[name] = value.into();
                        }
                        for (quantile, value) in &q.values {
                            item[quantile.to_string()] = (*value).into();
                        }
                    }
                }
            }
            if let Some(rate) = rate {
                item["rate"] = (*rate).into();
            }
            item
        });
    json!({
        "type": m.kind.as_str(),
        "name": m.name,
        "description": m.description,
        "labelNames": m.label_names,
        "unit": m.unit,
        "values": values.collect::<Vec<_>>(),
    })
}
