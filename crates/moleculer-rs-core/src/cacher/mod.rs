// Ported from moleculerjs/moleculer src/cachers/base.js

mod keygen;
mod memory;
mod middleware;

use std::time::Duration;

use serde_json::{Value, json};

use crate::{BoxFuture, Result};

pub use memory::{MemoryCacher, MemoryLruCacher};
pub(crate) use middleware::CacherMiddleware;

/// Cache storage. Set one with [`BrokerBuilder::cacher`](crate::BrokerBuilder::cacher).
pub trait Cacher: Send + Sync + 'static {
    /// Called when the broker is built, with its namespace.
    fn init(&self, _namespace: &str) {}

    /// Keys longer than this are cut and ended with a SHA-256 hash. `None` or below 44 means no limit.
    fn max_params_length(&self) -> Option<usize> {
        None
    }

    /// Returns the cached value, if any.
    fn get(&self, key: &str) -> BoxFuture<Result<Option<Value>>>;

    /// Stores a value. `ttl` overrides the default TTL of the cacher.
    fn set(&self, key: &str, value: Value, ttl: Option<Duration>) -> BoxFuture<Result<()>>;

    /// Removes keys.
    fn del(&self, keys: &[&str]) -> BoxFuture<Result<()>>;

    /// Removes every key matching one of the patterns (`?`, `*` and `**` wildcards), e.g. `["**"]`.
    fn clean(&self, patterns: &[&str]) -> BoxFuture<Result<()>>;
}

/// Cache settings of an action.
#[derive(Debug, Clone, PartialEq)]
pub struct CacheOptions {
    /// Caching is skipped when `false`.
    pub enabled: bool,
    /// Params (`id`, `user.id`) and meta (`#user.id`) paths that make up the cache key.
    /// `None` uses all params.
    pub keys: Option<Vec<String>>,
    /// Time to live. `None` uses the cacher default.
    pub ttl: Option<Duration>,
}

impl Default for CacheOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            keys: None,
            ttl: None,
        }
    }
}

impl CacheOptions {
    /// Caches the action by all its params.
    pub fn new() -> Self {
        Self::default()
    }

    /// Builds the cache key from these params and meta paths only.
    pub fn keys<I, S>(mut self, keys: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.keys = Some(keys.into_iter().map(Into::into).collect());
        self
    }

    /// Sets the time to live.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// Reads the `cache` field of an action in `INFO`: `true` or `{ keys, ttl, enabled }`.
    pub(crate) fn from_info(value: Option<&Value>) -> Option<Self> {
        match value? {
            Value::Bool(true) => Some(Self::default()),
            Value::Object(obj) => {
                let keys = obj.get("keys").and_then(Value::as_array).map(|keys| {
                    keys.iter()
                        .filter_map(Value::as_str)
                        .map(String::from)
                        .collect()
                });
                let ttl = obj
                    .get("ttl")
                    .and_then(Value::as_f64)
                    .filter(|t| *t > 0.0)
                    .map(Duration::from_secs_f64);
                let enabled = obj.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                Some(Self { enabled, keys, ttl })
            }
            _ => None,
        }
    }

    /// The `cache` field of an action in `INFO`.
    pub(crate) fn to_info(&self) -> Value {
        if self.keys.is_none() && self.ttl.is_none() && self.enabled {
            return Value::Bool(true);
        }
        let mut obj = json!({ "enabled": self.enabled });
        if let Some(keys) = &self.keys {
            obj["keys"] = json!(keys);
        }
        if let Some(ttl) = self.ttl {
            obj["ttl"] = if ttl.subsec_nanos() == 0 {
                json!(ttl.as_secs())
            } else {
                json!(ttl.as_secs_f64())
            };
        }
        obj
    }
}
