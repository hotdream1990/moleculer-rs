// Text of the console reporter: the lines of a metric list, with ANSI colors.

use std::sync::Arc;

use serde_json::{Map, Value};

use crate::common::{Naming, js_text, label_text, ordered};

pub(crate) type Logger = Arc<dyn Fn(&str) + Send + Sync>;

pub(crate) struct Printer {
    pub colors: bool,
    pub naming: Naming,
    pub logger: Option<Logger>,
}

impl Printer {
    /// Colors `s`. Control characters are dropped first: labels come from other nodes, and an
    /// escape sequence or line break in one would forge log lines or drive the terminal.
    fn paint(&self, code: &str, s: &str) -> String {
        let s: String = s.chars().filter(|c| !c.is_control()).collect();
        match self.colors {
            true => format!("\x1b[{code}m{s}\x1b[39m\x1b[22m"),
            false => s,
        }
    }

    fn log(&self, line: &str) {
        match &self.logger {
            Some(logger) => logger(line),
            None => tracing::info!("{line}"),
        }
    }

    pub fn print(&mut self, list: &[Value]) {
        if list.is_empty() {
            return;
        }
        let n = list.len();
        self.log(&self.paint(
            "90",
            &format!("------------------- [ METRICS START ({n}) ] -------------------"),
        ));
        for metric in list {
            let kind = text(&metric["type"]);
            let name = self.naming.metric(&text(&metric["name"]));
            self.log(&format!(
                "{} {}",
                self.paint("1;36", &name),
                self.paint("90", &format!("({kind})"))
            ));
            let values = metric["values"].as_array().map_or(&[][..], Vec::as_slice);
            if values.is_empty() {
                self.log(&self.paint("90", "  <no values>"));
            }
            let unit = metric["unit"].as_str().map(|u| match u {
                "GHz" => u.to_owned(),
                _ => format!("{u}s"),
            });
            for item in values {
                let labels = self.labels(metric, &item["labels"]);
                let val = self.value(&kind, item);
                let unit = unit
                    .as_deref()
                    .map_or(String::new(), |u| self.paint("90", u));
                self.log(&format!("  {labels}: {val} {unit}"));
            }
            self.log("");
        }
        self.log(&self.paint(
            "90",
            &format!("-------------------- [ METRICS END ({n}) ] --------------------"),
        ));
    }

    fn labels(&self, metric: &Value, labels: &Value) -> String {
        let pairs = ordered(metric, labels);
        if pairs.is_empty() {
            return self.paint("90", "{}");
        }
        let pairs: Vec<String> = pairs
            .into_iter()
            .map(|(k, v)| {
                let name = self.naming.label(k);
                format!(
                    "{}: {}",
                    self.paint("90", &name),
                    self.paint("35", &label_text(v))
                )
            })
            .collect();
        format!(
            "{}{}{}",
            self.paint("90", "{"),
            pairs.join(", "),
            self.paint("90", "}")
        )
    }

    fn value(&self, kind: &str, item: &Value) -> String {
        let rate = item.get("rate").and_then(Value::as_f64);
        if kind != "histogram" {
            let mut val = match js_text(&item["value"]).as_str() {
                "" => self.paint("90", "<empty string>"),
                v => self.paint("1;32", v),
            };
            if let Some(r) = rate {
                val = format!(
                    "{val}{}{}",
                    self.paint("90", " | Rate: "),
                    self.paint("1;32", &format!("{r:.2}"))
                );
            }
            return val;
        }
        let mut parts = vec![format!("Count: {}", js_text(&item["count"]))];
        if let Some(buckets) = item["buckets"].as_object() {
            // the map is sorted as text: 1, 10, 100, 25
            let mut buckets = numbered(buckets);
            buckets.sort_by(|a, b| a.0.total_cmp(&b.0));
            parts.extend(
                buckets
                    .into_iter()
                    .map(|(b, v)| format!("{b}: {}", dash(v, js_text))),
            );
        }
        if let Some(found) = item["quantiles"].as_object() {
            for (label, key) in [
                ("Min", "min"),
                ("Mean", "mean"),
                ("Var", "variance"),
                ("StdDev", "stdDev"),
                ("Max", "max"),
            ] {
                parts.push(format!("{label}: {}", fixed(&item[key])));
            }
            let mut quantiles: Vec<(f64, &Value)> = numbered(found);
            quantiles.sort_by(|a, b| a.0.total_cmp(&b.0));
            parts.extend(
                quantiles
                    .into_iter()
                    .map(|(q, v)| format!("{q}: {}", fixed(v))),
            );
        }
        if let Some(r) = rate {
            parts.push(format!("Rate: {r:.2}"));
        }
        self.paint("1;32", &parts.join(" | "))
    }
}

/// The buckets or quantiles of a histogram item, keyed by their number.
fn numbered(found: &Map<String, Value>) -> Vec<(f64, &Value)> {
    found
        .iter()
        .filter_map(|(k, v)| k.parse::<f64>().ok().map(|q| (q, v)))
        .collect()
}

fn text(v: &Value) -> String {
    js_text(v)
}

fn dash(v: &Value, f: fn(&Value) -> String) -> String {
    if v.is_null() { "-".into() } else { f(v) }
}

fn fixed(v: &Value) -> String {
    v.as_f64().map_or("-".into(), |f| format!("{f:.2}"))
}
