// Per-action fault options in INFO, in the shape of Moleculer's action schema:
// `bulkhead`, `retryPolicy` and `circuitBreaker` (src/middlewares/{bulkhead,retry,circuit-breaker}.js).

use std::time::Duration;

use serde_json::{Map, Value, json};

use super::{Bulkhead, CircuitBreaker, RetryPolicy};

impl Bulkhead {
    pub(crate) fn to_info(self) -> Value {
        json!({
            "enabled": self.enabled,
            "concurrency": self.concurrency,
            "maxQueueSize": self.max_queue_size,
        })
    }
}

impl RetryPolicy {
    pub(crate) fn to_info(self) -> Value {
        json!({
            "enabled": self.enabled,
            "retries": self.retries,
            "delay": millis(self.delay),
            "maxDelay": millis(self.max_delay),
            "factor": self.factor,
        })
    }

    /// The policy of a remote action, merged over `base` as Moleculer merges it over the
    /// broker's options.
    pub(crate) fn from_info(value: Option<&Value>, base: Self) -> Option<Self> {
        let obj = value?.as_object()?;
        Some(Self {
            enabled: flag(obj, "enabled", base.enabled),
            retries: number(obj, "retries").map_or(base.retries, |n| n as u32),
            delay: number(obj, "delay").map_or(base.delay, from_millis),
            max_delay: number(obj, "maxDelay").map_or(base.max_delay, from_millis),
            factor: number(obj, "factor").unwrap_or(base.factor),
            check: base.check,
        })
    }
}

impl CircuitBreaker {
    pub(crate) fn to_info(self) -> Value {
        json!({
            "enabled": self.enabled,
            "threshold": self.threshold,
            "windowTime": self.window_time.as_secs_f64(),
            "minRequestCount": self.min_request_count,
            "halfOpenTime": millis(self.half_open_time),
        })
    }

    /// The breaker of a remote action, merged over `base` as Moleculer merges it over the
    /// broker's options. `windowTime` is in seconds there, `halfOpenTime` in milliseconds.
    pub(crate) fn from_info(value: Option<&Value>, base: Self) -> Option<Self> {
        let obj = value?.as_object()?;
        let seconds = |s: f64| Duration::try_from_secs_f64(s).unwrap_or(base.window_time);
        Some(Self {
            enabled: flag(obj, "enabled", base.enabled),
            threshold: number(obj, "threshold").unwrap_or(base.threshold),
            window_time: number(obj, "windowTime").map_or(base.window_time, seconds),
            min_request_count: number(obj, "minRequestCount")
                .map_or(base.min_request_count, |n| n as u32),
            half_open_time: number(obj, "halfOpenTime").map_or(base.half_open_time, from_millis),
            check: base.check,
        })
    }
}

fn millis(d: Duration) -> u64 {
    u64::try_from(d.as_millis()).unwrap_or(u64::MAX)
}

fn from_millis(ms: f64) -> Duration {
    Duration::try_from_secs_f64(ms / 1000.0).unwrap_or_default()
}

fn number(obj: &Map<String, Value>, key: &str) -> Option<f64> {
    obj.get(key)?.as_f64().filter(|n| *n >= 0.0)
}

fn flag(obj: &Map<String, Value>, key: &str, default: bool) -> bool {
    obj.get(key).and_then(Value::as_bool).unwrap_or(default)
}
