// Shared by the reporters: naming, number text, change tracking and the interval task.

use std::{collections::HashMap, future::Future, sync::Arc, sync::Mutex, time::Duration};

use serde_json::Value;
use tokio::{task::JoinHandle, time::MissedTickBehavior};

pub(crate) type Formatter = Arc<dyn Fn(&str) -> String + Send + Sync>;

/// Naming options of the base reporter of Moleculer: `metricNamePrefix`, `metricNameSuffix`,
/// `metricNameFormatter` and `labelNameFormatter`.
#[derive(Default, Clone)]
pub(crate) struct Naming {
    pub prefix: String,
    pub suffix: String,
    pub metric_formatter: Option<Formatter>,
    pub label_formatter: Option<Formatter>,
}

impl Naming {
    pub fn metric(&self, name: &str) -> String {
        let name = format!("{}{}{}", self.prefix, name, self.suffix);
        match &self.metric_formatter {
            Some(format) => format(&name),
            None => name,
        }
    }

    pub fn label(&self, name: &str) -> String {
        match &self.label_formatter {
            Some(format) => format(name),
            None => name.to_owned(),
        }
    }
}

/// The builder methods of [`Naming`], for a reporter with a `naming` field.
macro_rules! naming_setters {
    () => {
        /// Text put before the metric names.
        pub fn prefix(mut self, prefix: impl Into<String>) -> Self {
            self.naming.prefix = prefix.into();
            self
        }

        /// Text put after the metric names.
        pub fn suffix(mut self, suffix: impl Into<String>) -> Self {
            self.naming.suffix = suffix.into();
            self
        }

        /// Rewrites every metric name, after the prefix and suffix are added.
        pub fn metric_name_formatter(
            mut self,
            format: impl Fn(&str) -> String + Send + Sync + 'static,
        ) -> Self {
            self.naming.metric_formatter = Some(std::sync::Arc::new(format));
            self
        }

        /// Rewrites every label name.
        pub fn label_name_formatter(
            mut self,
            format: impl Fn(&str) -> String + Send + Sync + 'static,
        ) -> Self {
            self.naming.label_formatter = Some(std::sync::Arc::new(format));
            self
        }
    };
}
pub(crate) use naming_setters;

/// The labels of a series in the order of the metric's `labelNames`, as Moleculer's `pick` keeps
/// them. A JSON object is sorted by name, so the order has to come from the metric.
pub(crate) fn ordered<'a>(metric: &'a Value, labels: &'a Value) -> Vec<(&'a str, &'a Value)> {
    let names = metric["labelNames"].as_array().into_iter().flatten();
    names
        .filter_map(|n| n.as_str())
        .filter_map(|n| Some((n, labels.get(n)?)))
        .collect()
}

/// A label value as JS prints it in a template string: `null` is `null`.
pub(crate) fn label_text(v: &Value) -> String {
    match v {
        Value::Null => "null".to_owned(),
        v => js_text(v),
    }
}

/// A JSON value as JS prints it: whole numbers without a decimal point.
pub(crate) fn js_text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        Value::Number(n) => match n.as_f64() {
            Some(f) if f.fract() == 0.0 && f.abs() < 1e15 => format!("{}", f as i64),
            _ => n.to_string(),
        },
        other => other.to_string(),
    }
}

/// Keeps what each key had last time, to tell what changed since.
#[derive(Default)]
pub(crate) struct Changes(HashMap<String, String>);

impl Changes {
    /// True when `item` (a series, or a list of them) differs from the last call with the same
    /// `key`; the timestamps are ignored.
    pub fn changed(&mut self, key: String, item: &Value) -> bool {
        let mut item = item.clone();
        match &mut item {
            Value::Array(list) => list.iter_mut().for_each(without_timestamp),
            other => without_timestamp(other),
        }
        let now = item.to_string();
        self.0.insert(key, now.clone()).is_none_or(|old| old != now)
    }
}

fn without_timestamp(item: &mut Value) {
    if let Some(obj) = item.as_object_mut() {
        obj.remove("timestamp");
    }
}

/// The task that runs a job every interval; stopped by `stop` or when replaced.
#[derive(Default)]
pub(crate) struct Ticker(Mutex<Option<JoinHandle<()>>>);

impl Ticker {
    /// Runs `job` every `interval`, the first time after one interval. A zero interval runs nothing.
    pub fn start<F, Fut>(&self, interval: Duration, mut job: F)
    where
        F: FnMut() -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send,
    {
        if interval.is_zero() {
            return;
        }
        let task = tokio::spawn(async move {
            let mut ticks = tokio::time::interval(interval);
            // a job slower than the interval must not be followed by a burst
            ticks.set_missed_tick_behavior(MissedTickBehavior::Skip);
            ticks.tick().await;
            loop {
                ticks.tick().await;
                job().await;
            }
        });
        if let Some(old) = self
            .0
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .replace(task)
        {
            old.abort();
        }
    }

    pub fn stop(&self) {
        if let Some(task) = self.0.lock().unwrap_or_else(|e| e.into_inner()).take() {
            task.abort();
        }
    }
}
