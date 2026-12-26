// Ported from moleculerjs/moleculer src/metrics/reporters/prometheus.js (generatePrometheusResponse)

use std::fmt::Write;

use std::sync::Arc;

use moleculer_rs_core::metrics::{
    HistogramSnapshot, MetricFilter, MetricKind, MetricRegistry, MetricSnapshot, SeriesValue,
};

/// Rewrites a metric or label name.
pub(crate) type Formatter = Arc<dyn Fn(&str) -> String + Send + Sync>;

/// Reporter options of the base reporter of Moleculer, and `defaultLabels`.
#[derive(Clone, Default)]
pub(crate) struct Options {
    pub filter: MetricFilter,
    pub prefix: String,
    pub suffix: String,
    /// Replaces `namespace` and `nodeID`.
    pub default_labels: Option<Vec<(String, String)>>,
    /// `metricNameFormatter`: runs on the name with prefix and suffix, before `.` and `-`
    /// become `_`.
    pub metric_name_formatter: Option<Formatter>,
    /// `labelNameFormatter`: runs on every label name, `le` and `quantile` too.
    pub label_name_formatter: Option<Formatter>,
}

type Labels = [(String, String)];

/// Renders the metrics in the Prometheus text format, with `namespace` and `nodeID` labels
/// unless `default_labels` are set.
pub(crate) fn render(registry: &MetricRegistry, opts: &Options) -> String {
    let defaults = opts.default_labels.clone().unwrap_or_else(|| {
        vec![
            ("namespace".to_owned(), registry.namespace().to_owned()),
            ("nodeID".to_owned(), registry.node_id().to_owned()),
        ]
    });
    let mut out = String::new();
    for metric in registry.snapshot() {
        // `os.datetime.*` would add a series per second
        if metric.series.is_empty()
            || !opts.filter.matches_name(&metric.name)
            || metric.name.starts_with("os.datetime")
        {
            continue;
        }
        render_metric(&mut out, opts, &defaults, &metric);
    }
    // Moleculer ends the text after the last line, without another blank line
    if out.ends_with("\n\n") {
        out.pop();
    }
    out
}

fn render_metric(out: &mut String, opts: &Options, defaults: &Labels, metric: &MetricSnapshot) {
    let name = format!("{}{}{}", opts.prefix, metric.name, opts.suffix);
    let name = match &opts.metric_name_formatter {
        Some(format) => format(&name),
        None => name,
    };
    let name = valid_name(&name, true);
    let help = if metric.description.is_empty() {
        let unit = metric.unit.as_deref().map(|u| format!(" ({u})"));
        format!("{}{}", metric.name, unit.unwrap_or_default())
    } else {
        metric.description.clone()
    };
    let help = help.replace('\\', "\\\\").replace('\n', "\\n");
    let kind = match metric.kind {
        MetricKind::Info => "gauge",
        kind => kind.as_str(),
    };
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
    for series in &metric.series {
        let labels: Vec<(String, String)> = series
            .labels
            .iter()
            .map(|(k, v)| (k.clone(), v.to_string()))
            .collect();
        let at = Lines {
            opts,
            defaults,
            labels: &labels,
        };
        // Moleculer leaves a rate out while it is zero
        let rate = series.rate.filter(|r| *r != 0.0);
        match &series.value {
            SeriesValue::Value(v) => {
                at.put(out, &name, &[], v);
                if let Some(rate) = rate {
                    at.put(out, &format!("{name}_rate"), &[], &rate);
                }
            }
            SeriesValue::Info(v) => {
                let v = v.as_deref().unwrap_or("null");
                at.put(out, &name, &[("value", v)], &1);
            }
            SeriesValue::Histogram(h) => histogram(out, &at, &name, h, rate),
            // A kind this version does not know is left out of the text
            _ => {}
        }
    }
    out.push('\n');
}

fn histogram(out: &mut String, at: &Lines, name: &str, h: &HistogramSnapshot, rate: Option<f64>) {
    for (bound, count) in &h.buckets {
        let le = bound.to_string();
        at.put(out, &format!("{name}_bucket"), &[("le", &le)], count);
    }
    if !h.buckets.is_empty() {
        at.put(out, &format!("{name}_bucket"), &[("le", "+Inf")], &h.count);
    }
    let q = h.quantiles.as_ref();
    for (quantile, v) in q.iter().flat_map(|q| &q.values) {
        let quantile = quantile.to_string();
        at.put(out, name, &[("quantile", &quantile)], &num(*v));
    }
    if let Some(q) = q {
        // Moleculer adds these only to histograms with quantiles
        at.put(out, &format!("{name}_sum"), &[], &h.sum);
        at.put(out, &format!("{name}_count"), &[], &h.count);
        let stats = [
            ("min", q.min),
            ("mean", q.mean),
            ("variance", q.variance),
            ("stddev", q.std_dev),
            ("max", q.max),
        ];
        for (suffix, v) in stats {
            at.put(out, &format!("{name}_{suffix}"), &[], &num(v));
        }
    }
    if let Some(rate) = rate {
        at.put(out, &format!("{name}_rate"), &[], &rate);
    }
}

fn num(v: Option<f64>) -> String {
    v.map_or_else(|| "NaN".to_owned(), |v| v.to_string())
}

/// The labels of the lines of one series.
struct Lines<'a> {
    opts: &'a Options,
    defaults: &'a Labels,
    labels: &'a Labels,
}

impl Lines<'_> {
    fn put(
        &self,
        out: &mut String,
        name: &str,
        extra: &[(&str, &str)],
        value: &dyn std::fmt::Display,
    ) {
        // `Object.assign`: a repeated name keeps its first position and takes the last value
        let mut all: Vec<(&str, &str)> =
            Vec::with_capacity(self.defaults.len() + self.labels.len() + extra.len());
        let named = self.defaults.iter().chain(self.labels);
        for (k, v) in named
            .map(|(k, v)| (k.as_str(), v.as_str()))
            .chain(extra.iter().copied())
        {
            match all.iter_mut().find(|(name, _)| *name == k) {
                Some(slot) => slot.1 = v,
                None => all.push((k, v)),
            }
        }
        let pairs: Vec<String> = all
            .into_iter()
            .map(|(k, v)| {
                let k = match &self.opts.label_name_formatter {
                    Some(format) => format(k),
                    None => k.to_owned(),
                };
                let k = valid_name(&k, false);
                format!("{k}=\"{}\"", escape(v))
            })
            .collect();
        let braces = if pairs.is_empty() {
            String::new()
        } else {
            format!("{{{}}}", pairs.join(","))
        };
        let _ = writeln!(out, "{name}{braces} {value}");
    }
}

/// The name with `_` for what Prometheus does not take in one: a single bad name fails the whole
/// scrape. Moleculer replaces only `.` and `-`. A metric name may also have `:`.
fn valid_name(name: &str, metric: bool) -> String {
    let valid = |c: char| c.is_ascii_alphanumeric() || c == '_' || (metric && c == ':');
    let name = name.replace(|c| !valid(c), "_");
    match name.starts_with(|c: char| c.is_ascii_digit()) || name.is_empty() {
        true => format!("_{name}"),
        false => name,
    }
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
