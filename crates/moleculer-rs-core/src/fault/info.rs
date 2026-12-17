// Per-action fault options in INFO, in the shape of Moleculer's action schema:
// `bulkhead`, `retryPolicy` and `circuitBreaker` (src/middlewares/{bulkhead,retry,circuit-breaker}.js).

use std::time::Duration;

use serde_json::{Map, Value};

use super::{CircuitBreaker, RetryPolicy};
use crate::action::{BulkheadOptions, CircuitBreakerOptions, RetryOptions};

// What an action declares, without the broker's options merged in: Moleculer publishes the
// action schema as it is, and callers fill the rest from their own options.
impl BulkheadOptions {
    pub(crate) fn to_info(self) -> Value {
        let mut info = Map::new();
        put(&mut info, "enabled", self.enabled);
        put(&mut info, "concurrency", self.concurrency);
        put(&mut info, "maxQueueSize", self.max_queue_size);
        Value::Object(info)
    }
}

impl RetryOptions {
    pub(crate) fn to_info(self) -> Value {
        let mut info = Map::new();
        put(&mut info, "enabled", self.enabled);
        put(&mut info, "retries", self.retries);
        put(&mut info, "delay", self.delay.map(millis));
        put(&mut info, "maxDelay", self.max_delay.map(millis));
        put(&mut info, "factor", self.factor);
        Value::Object(info)
    }
}

impl CircuitBreakerOptions {
    pub(crate) fn to_info(self) -> Value {
        let mut info = Map::new();
        put(&mut info, "enabled", self.enabled);
        put(&mut info, "threshold", self.threshold);
        put(
            &mut info,
            "windowTime",
            self.window_time.map(|t| t.as_secs_f64()),
        );
        put(&mut info, "minRequestCount", self.min_request_count);
        put(&mut info, "halfOpenTime", self.half_open_time.map(millis));
        Value::Object(info)
    }
}

fn put(info: &mut Map<String, Value>, key: &str, value: Option<impl Into<Value>>) {
    if let Some(value) = value {
        info.insert(key.into(), value.into());
    }
}

impl RetryPolicy {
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
