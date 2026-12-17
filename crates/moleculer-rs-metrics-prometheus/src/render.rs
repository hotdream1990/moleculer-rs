// Ported from moleculerjs/moleculer src/metrics/reporters/prometheus.js (generatePrometheusResponse)

use std::fmt::Write;

use moleculer_rs_core::metrics::{
    HistogramSnapshot, MetricFilter, MetricKind, MetricRegistry, MetricSnapshot, SeriesValue,
};

/// Reporter options of the base reporter of Moleculer, and `defaultLabels`.
#[derive(Clone, Default)]
pub(crate) struct Options {
    pub filter: MetricFilter,
    pub prefix: String,
    pub suffix: String,
    /// Replaces `namespace` and `nodeID`.
    pub default_labels: Option<Vec<(String, String)>>,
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
    out
}

fn render_metric(out: &mut String, opts: &Options, defaults: &Labels, metric: &MetricSnapshot) {
    let name = format!("{}{}{}", opts.prefix, metric.name, opts.suffix).replace(['.', '-'], "_");
    let help = if metric.description.is_empty() {
        let unit = metric.unit.as_deref().map(|u| format!(" ({u})"));
        format!("{}{}", metric.name, unit.unwrap_or_default())
    } else {
        metric.description.clone()
    };
    let kind = match metric.kind {
        MetricKind::Info => "gauge",
        kind => kind.as_str(),
    };
    let _ = writeln!(out, "# HELP {name} {help}\n# TYPE {name} {kind}");
    for ((labels, value), rate) in metric.series.iter().zip(&metric.rates) {
        match value {
            SeriesValue::Value(v) => {
                line(out, &name, defaults, labels, &[], v);
                if let Some(rate) = rate {
                    line(out, &format!("{name}_rate"), defaults, labels, &[], rate);
                }
            }
            SeriesValue::Info(v) => line(out, &name, defaults, labels, &[("value", v)], &1),
            SeriesValue::Histogram(h) => histogram(out, &name, defaults, labels, h, *rate),
        }
    }
    out.push('\n');
}

fn histogram(
    out: &mut String,
    name: &str,
    defaults: &Labels,
    labels: &Labels,
    h: &HistogramSnapshot,
    rate: Option<f64>,
) {
    for (bound, count) in &h.buckets {
        line(
            out,
            &format!("{name}_bucket"),
            defaults,
            labels,
            &[("le", &bound.to_string())],
            count,
        );
    }
    if !h.buckets.is_empty() {
        line(
            out,
            &format!("{name}_bucket"),
            defaults,
            labels,
            &[("le", "+Inf")],
            &h.count,
        );
    }
    let q = h.quantiles.as_ref();
    for (quantile, v) in q.iter().flat_map(|q| &q.values) {
        line(
            out,
            name,
            defaults,
            labels,
            &[("quantile", &quantile.to_string())],
            &num(*v),
        );
    }
    if let Some(q) = q {
        // Moleculer adds these only to histograms with quantiles
        line(out, &format!("{name}_sum"), defaults, labels, &[], &h.sum);
        line(
            out,
            &format!("{name}_count"),
            defaults,
            labels,
            &[],
            &h.count,
        );
        let stats = [
            ("min", q.min),
            ("mean", q.mean),
            ("variance", q.variance),
            ("stddev", q.std_dev),
            ("max", q.max),
        ];
        for (suffix, v) in stats {
            line(
                out,
                &format!("{name}_{suffix}"),
                defaults,
                labels,
                &[],
                &num(v),
            );
        }
    }
    if let Some(rate) = rate {
        line(out, &format!("{name}_rate"), defaults, labels, &[], &rate);
    }
}

fn num(v: Option<f64>) -> String {
    v.map_or_else(|| "NaN".to_owned(), |v| v.to_string())
}

fn line(
    out: &mut String,
    name: &str,
    defaults: &Labels,
    labels: &Labels,
    extra: &[(&str, &str)],
    value: &dyn std::fmt::Display,
) {
    // `Object.assign`: a repeated name keeps its first position and takes the last value
    let mut all: Vec<(&str, &str)> =
        Vec::with_capacity(defaults.len() + labels.len() + extra.len());
    let named = defaults.iter().chain(labels);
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
        .map(|(k, v)| format!("{k}=\"{}\"", escape(v)))
        .collect();
    let braces = if pairs.is_empty() {
        String::new()
    } else {
        format!("{{{}}}", pairs.join(","))
    };
    let _ = writeln!(out, "{name}{braces} {value}");
}

fn escape(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('"', "\\\"")
        .replace('\n', "\\n")
}
