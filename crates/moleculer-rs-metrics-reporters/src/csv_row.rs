// Header and fields of one CSV row.

use serde_json::{Map, Value};

use crate::common::{Naming, js_text, label_text, ordered};

/// `Some((headers, data))`, or `None` when the item has no value to write.
pub(crate) fn row(name: &str, metric: &Value, item: &Value) -> Option<(Vec<String>, Vec<String>)> {
    let mut headers = vec!["Timestamp".to_owned(), "Metric".to_owned()];
    let mut data = vec![js_text(&item["timestamp"]), name.to_owned()];
    for label in metric["labelNames"].as_array().into_iter().flatten() {
        headers.push(format!("Label {}", js_text(label)));
        data.push(text_field(&item["labels"][js_text(label)]));
    }
    if metric["type"] != "histogram" {
        if item["value"].is_null() {
            return None;
        }
        headers.push("Value".into());
        data.push(text_field(&item["value"]));
        return Some((headers, data));
    }
    let mut add = |h: String, v: &Value| {
        headers.push(h);
        data.push(js_text(v));
    };
    add("Count".into(), &item["count"]);
    add("Sum".into(), &item["sum"]);
    for (b, v) in item["buckets"].as_object().into_iter().flatten() {
        add(format!("Bucket_{b}"), v);
    }
    if let Some(found) = item["quantiles"].as_object() {
        for (h, k) in [
            ("Min", "min"),
            ("Mean", "mean"),
            ("Var", "variance"),
            ("StdDev", "stdDev"),
            ("Max", "max"),
        ] {
            add(h.into(), &item[k]);
        }
        let mut qs: Vec<(f64, &str, &Value)> = quantile_entries(found);
        qs.sort_by(|a, b| a.0.total_cmp(&b.0));
        for (_, k, v) in qs {
            add(format!("Quantile_{k}"), v);
        }
    }
    Some((headers, data))
}

/// A value as text; a string that a spreadsheet would run as a formula gets a leading `'`.
fn text_field(v: &Value) -> String {
    let text = js_text(v);
    if v.is_string() && text.starts_with(['=', '+', '-', '@', '\t', '\r']) {
        return format!("'{text}");
    }
    text
}

/// `k=v--k=v` with spaces as `_` and the characters `|&:;$%@"<>()+,/?\*` and control characters
/// removed, so a label value cannot leave the folder or break a file name.
pub(crate) fn labels_text(metric: &Value, labels: &Value, naming: &Naming) -> String {
    let text = ordered(metric, labels)
        .into_iter()
        .map(|(k, v)| format!("{}={}", naming.label(k), label_text(v)))
        .collect::<Vec<_>>()
        .join("--");
    text.chars()
        .filter_map(|c| match c {
            c if c.is_whitespace() => Some('_'),
            '|' | '&' | ':' | ';' | '$' | '%' | '@' | '"' | '<' | '>' | '(' | ')' | '+' | ','
            | '/' | '?' | '\\' | '*' => None,
            c if c.is_control() => None,
            c => Some(c),
        })
        .collect()
}

/// The quantiles of a histogram item, keyed by their number.
fn quantile_entries(found: &Map<String, Value>) -> Vec<(f64, &str, &Value)> {
    found
        .iter()
        .filter_map(|(k, v)| k.parse::<f64>().ok().map(|q| (q, k.as_str(), v)))
        .collect()
}
