// Ported from moleculerjs/moleculer src/metrics/registry.js (list) and types/*.js (toObject)

use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{Map, Value, json};

use super::{MetricRegistry, MetricSnapshot, SeriesSnapshot, SeriesValue, label::number_json};
use crate::pattern::matches;

/// Which metrics to list, as the `$node.metrics` params. Empty lists keep everything.
///
/// `#[non_exhaustive]`: build it with `MetricFilter::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Default, Clone)]
#[non_exhaustive]
pub struct MetricFilter {
    /// Metric types, e.g. `counter`.
    pub types: Vec<String>,
    /// Name patterns to keep, e.g. `moleculer.request.*`.
    pub includes: Vec<String>,
    /// Name patterns to drop.
    pub excludes: Vec<String>,
}

impl MetricFilter {
    /// Keeps only these metric types, e.g. `counter`. Default: all types.
    pub fn types<I, S>(mut self, types: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.types = types.into_iter().map(Into::into).collect();
        self
    }

    /// Keeps only the metrics whose name matches one of these patterns, e.g.
    /// `moleculer.request.*`. Default: all names.
    pub fn includes<I, S>(mut self, includes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.includes = includes.into_iter().map(Into::into).collect();
        self
    }

    /// Drops the metrics whose name matches one of these patterns. Default: none dropped.
    pub fn excludes<I, S>(mut self, excludes: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.excludes = excludes.into_iter().map(Into::into).collect();
        self
    }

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
    let values = m.series.iter().map(|s| series_object(s, now));
    let mut object = json!({
        "type": m.kind.as_str(),
        "name": m.name,
        "labelNames": m.label_names,
        "values": values.collect::<Vec<_>>(),
    });
    // Moleculer leaves out what a metric was registered without
    if !m.description.is_empty() {
        object["description"] = m.description.as_str().into();
    }
    if let Some(unit) = &m.unit {
        object["unit"] = unit.as_str().into();
    }
    object
}

fn series_object(series: &SeriesSnapshot, now: u64) -> Value {
    let labels: Map<String, Value> = series
        .labels
        .iter()
        .map(|(name, value)| (name.clone(), value.to_json()))
        .collect();
    let mut item = json!({ "key": series.key, "labels": labels, "timestamp": now });
    match &series.value {
        SeriesValue::Value(v) => item["value"] = number_json(*v),
        SeriesValue::Info(text) => item["value"] = text.as_deref().into(),
        SeriesValue::Histogram(h) => {
            item["count"] = h.count.into();
            item["sum"] = number_json(h.sum);
            item["lastValue"] = h.last_value.map_or(Value::Null, number_json);
            if !h.buckets.is_empty() {
                let buckets = h
                    .buckets
                    .iter()
                    .map(|(le, n)| (le.to_string(), Value::from(*n)));
                item["buckets"] = Value::Object(buckets.collect());
            }
            if let Some(q) = &h.quantiles {
                let stats = [
                    ("min", q.min),
                    ("mean", q.mean),
                    ("variance", q.variance),
                    ("stdDev", q.std_dev),
                    ("max", q.max),
                ];
                for (name, value) in stats {
                    item[name] = value.map_or(Value::Null, number_json);
                }
                // `undefined` in JS: `null` here, so every row has the same keys
                let values = q.values.iter().map(|(quantile, v)| {
                    (quantile.to_string(), v.map_or(Value::Null, number_json))
                });
                item["quantiles"] = Value::Object(values.collect());
            }
        }
    }
    if let Some(rate) = series.rate {
        item["rate"] = number_json(rate);
    }
    item
}
