// Ported from moleculerjs/moleculer src/metrics/reporters/prometheus.js (generatePrometheusResponse)

use std::fmt::Write;

use moleculer_rs_core::metrics::{
    HistogramSnapshot, MetricKind, MetricRegistry, MetricSnapshot, SeriesValue,
};

type Labels = [(String, String)];

/// Renders all metrics in the Prometheus text format, with `namespace` and `nodeID` labels.
pub(crate) fn render(registry: &MetricRegistry) -> String {
    let defaults = [
        ("namespace".to_owned(), registry.namespace().to_owned()),
        ("nodeID".to_owned(), registry.node_id().to_owned()),
    ];
    let mut out = String::new();
    for metric in registry.snapshot() {
        if !metric.series.is_empty() {
            render_metric(&mut out, &defaults, &metric);
        }
    }
    out
}

fn render_metric(out: &mut String, defaults: &Labels, metric: &MetricSnapshot) {
    let name = metric.name.replace(['.', '-'], "_");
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
    line(out, &format!("{name}_sum"), defaults, labels, &[], &h.sum);
    line(
        out,
        &format!("{name}_count"),
        defaults,
        labels,
        &[],
        &h.count,
    );
    if let Some(q) = q {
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
    let all = defaults
        .iter()
        .chain(labels)
        .map(|(k, v)| (k.as_str(), v.as_str()))
        .chain(extra.iter().copied());
    let pairs: Vec<String> = all.map(|(k, v)| format!("{k}=\"{}\"", escape(v))).collect();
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
