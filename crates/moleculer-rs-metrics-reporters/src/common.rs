// Shared by the reporters: naming, number text, change tracking and the interval task.

use std::{collections::HashMap, future::Future, sync::Mutex, time::Duration};

use serde_json::Value;
use tokio::task::JoinHandle;

/// Prefix and suffix of the metric names (`metricNamePrefix`, `metricNameSuffix`).
#[derive(Debug, Default, Clone)]
pub(crate) struct Naming {
    pub prefix: String,
    pub suffix: String,
}

impl Naming {
    pub fn metric(&self, name: &str) -> String {
        format!("{}{}{}", self.prefix, name, self.suffix)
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
    /// True when `item` differs from the last call with the same `key`; the timestamp is ignored.
    pub fn changed(&mut self, key: String, item: &Value) -> bool {
        let mut item = item.clone();
        if let Some(obj) = item.as_object_mut() {
            obj.remove("timestamp");
        }
        let now = item.to_string();
        self.0.insert(key, now.clone()).is_none_or(|old| old != now)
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
