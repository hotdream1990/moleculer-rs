// Ported from moleculerjs/moleculer src/cachers/base.js

mod keygen;
mod lock;
mod memory;
mod middleware;

use std::{sync::Arc, time::Duration};

use serde_json::{Value, json};

use crate::{BoxFuture, Context, Result, ServiceBroker, metrics::CacherMetrics};

/// Local that marks a call answered from the cache, read by the tracing middleware.
pub(crate) const CACHED_RESULT: &str = "$cachedResult";

pub use keygen::Keygen;
pub use lock::{LockOptions, Unlock};
pub use memory::{MemoryCacher, MemoryLruCacher};
pub(crate) use middleware::CacherMiddleware;

/// Cache storage. Set one with [`BrokerBuilder::cacher`](crate::BrokerBuilder::cacher).
pub trait Cacher: Send + Sync + 'static {
    /// The name of the type, for `$node.options`. One that wraps another at run time gives the
    /// name of that one.
    fn type_name(&self) -> &'static str {
        std::any::type_name::<Self>()
    }

    /// Called when the broker is built, with its namespace.
    fn init(&self, _namespace: &str) {}

    /// Called when the broker starts with metrics enabled. Count `get`, `set`, `del` and
    /// `clean` with it, as Moleculer's cachers do. Default: not counted.
    fn set_metrics(&self, _metrics: CacherMetrics) {}

    /// Called when the broker has started, with the broker, e.g. to broadcast `$cacher.error`
    /// events. Default: nothing.
    fn start(&self, _broker: &ServiceBroker) {}

    /// Called when the broker has stopped: closes connections. Default: nothing.
    fn close(&self) -> BoxFuture<Result<()>> {
        Box::pin(std::future::ready(Ok(())))
    }

    /// Whether the cache can be used right now. While it is `false`, as in Moleculer after a
    /// Redis client error, actions run without the cache. Default: always.
    fn connected(&self) -> bool {
        true
    }

    /// Whether the broker cleans this cache (`**`) when the transporter connects, as the memory
    /// cachers of Moleculer do, since `cache.clean` events may have been missed. Default: no.
    fn clean_on_connect(&self) -> bool {
        false
    }

    /// Keys longer than this are cut and ended with a SHA-256 hash. `None` or below 44 means no limit.
    fn max_params_length(&self) -> Option<usize> {
        None
    }

    /// Returns the cached value, if any.
    fn get(&self, key: &str) -> BoxFuture<Result<Option<Value>>>;

    /// Stores a value. `ttl` overrides the default TTL of the cacher.
    fn set(&self, key: &str, value: Value, ttl: Option<Duration>) -> BoxFuture<Result<()>>;

    /// Returns the cached value and the time it has left. `None` TTL means unknown or no expiry;
    /// `Some(ZERO)` means no expiry too, but is treated as stale (Redis answers `-1`, which
    /// Moleculer's refresh logic takes as a TTL below `stale_time`). Needed for `lock.stale_time`.
    fn get_with_ttl(&self, key: &str) -> BoxFuture<Result<(Option<Value>, Option<Duration>)>> {
        let got = self.get(key);
        Box::pin(async move { Ok((got.await?, None)) })
    }

    /// Takes the lock of a key, waiting for its turn. Default: no locking.
    fn lock(&self, _key: &str, _ttl: Option<Duration>) -> BoxFuture<Result<Unlock>> {
        Box::pin(std::future::ready(Ok(Unlock::none())))
    }

    /// Takes the lock of a key only if nobody holds it, else fails. Default: no locking.
    fn try_lock(&self, _key: &str, _ttl: Option<Duration>) -> BoxFuture<Result<Unlock>> {
        Box::pin(std::future::ready(Ok(Unlock::none())))
    }

    /// Replaces the default key generator of every action of this cacher.
    fn keygen(&self) -> Option<Keygen> {
        None
    }

    /// Removes keys.
    fn del(&self, keys: &[&str]) -> BoxFuture<Result<()>>;

    /// Removes every key matching one of the patterns (`?`, `*` and `**` wildcards), e.g. `["**"]`.
    fn clean(&self, patterns: &[&str]) -> BoxFuture<Result<()>>;
}

/// Decides per call whether the cache is used; see [`CacheOptions::enabled_if`].
#[derive(Clone)]
pub struct EnabledIf(Arc<dyn Fn(&Context) -> bool + Send + Sync>);

impl EnabledIf {
    pub(crate) fn call(&self, ctx: &Context) -> bool {
        (self.0)(ctx)
    }
}

impl std::fmt::Debug for EnabledIf {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("EnabledIf")
    }
}

impl PartialEq for EnabledIf {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

/// Cache settings of an action.
///
/// `#[non_exhaustive]`: build it with [`CacheOptions::new`] and the setters, or assign a public
/// field on a value. A struct literal does not compile outside this crate.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct CacheOptions {
    /// Caching is skipped when `false`.
    pub enabled: bool,
    /// Caching is skipped for the calls it answers `false` to, as the function form of
    /// `enabled` in Moleculer. Not published to other nodes.
    pub enabled_if: Option<EnabledIf>,
    /// Params (`id`, `user.id`) and meta (`#user.id`) paths that make up the cache key.
    /// `None` uses all params.
    pub keys: Option<Vec<String>>,
    /// Time to live. `None` uses the cacher default.
    pub ttl: Option<Duration>,
    /// Stampede protection. `None` means off.
    pub lock: Option<LockOptions>,
    /// Replaces the key generator of the cacher for this action.
    pub keygen: Option<Keygen>,
}

impl Default for CacheOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            enabled_if: None,
            keys: None,
            ttl: None,
            lock: None,
            keygen: None,
        }
    }
}

impl CacheOptions {
    /// Caches the action by all its params.
    pub fn new() -> Self {
        Self::default()
    }

    /// Turns caching on or off. Default: on.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Uses the cache only for the calls `enabled` answers `true` to, as `enabled` given as a
    /// function does in Moleculer.
    pub fn enabled_if(
        mut self,
        enabled: impl Fn(&Context) -> bool + Send + Sync + 'static,
    ) -> Self {
        self.enabled_if = Some(EnabledIf(Arc::new(enabled)));
        self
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

    /// Turns on stampede protection with default settings.
    pub fn lock(mut self) -> Self {
        self.lock = Some(LockOptions::default());
        self
    }

    /// Turns on stampede protection with these settings.
    pub fn lock_with(mut self, lock: LockOptions) -> Self {
        self.lock = Some(lock);
        self
    }

    /// Uses this key generator instead of the default one.
    pub fn keygen(mut self, keygen: Keygen) -> Self {
        self.keygen = Some(keygen);
        self
    }

    /// Reads the `cache` field of an action in `INFO`: `true` or `{ keys, ttl, enabled, lock }`.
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
                let ttl = secs(obj.get("ttl"));
                let enabled = obj.get("enabled").and_then(Value::as_bool).unwrap_or(true);
                // `lock: true` or an object, which is on unless `enabled: false`
                let lock = match obj.get("lock") {
                    Some(Value::Bool(true)) => Some(LockOptions::default()),
                    Some(Value::Object(l)) => Some(LockOptions {
                        enabled: l.get("enabled").and_then(Value::as_bool).unwrap_or(true),
                        // `lock.ttl` is in milliseconds, `staleTime` and `ttl` in seconds
                        ttl: millis(l.get("ttl")),
                        stale_time: secs(l.get("staleTime")),
                    }),
                    _ => None,
                };
                Some(Self {
                    enabled,
                    enabled_if: None,
                    keys,
                    ttl,
                    lock,
                    keygen: None,
                })
            }
            _ => None,
        }
    }

    /// The `cache` field of an action in `INFO`.
    pub(crate) fn to_info(&self) -> Value {
        if self.keys.is_none() && self.ttl.is_none() && self.lock.is_none() && self.enabled {
            return Value::Bool(true);
        }
        let mut obj = json!({ "enabled": self.enabled });
        if let Some(keys) = &self.keys {
            obj["keys"] = json!(keys);
        }
        if let Some(ttl) = self.ttl {
            obj["ttl"] = to_secs(ttl);
        }
        if let Some(lock) = &self.lock {
            let mut l = json!({ "enabled": lock.enabled });
            if let Some(ttl) = lock.ttl {
                l["ttl"] = to_millis(ttl);
            }
            if let Some(stale) = lock.stale_time {
                l["staleTime"] = to_secs(stale);
            }
            obj["lock"] = l;
        }
        obj
    }
}

// These read numbers a peer sent in `INFO`: a value `Duration` cannot hold (`1e30`) is "not set",
// as `from_secs_f64` would panic on it.
fn secs(value: Option<&Value>) -> Option<Duration> {
    value
        .and_then(Value::as_f64)
        .filter(|t| *t > 0.0)
        .and_then(|t| Duration::try_from_secs_f64(t).ok())
}

fn millis(value: Option<&Value>) -> Option<Duration> {
    value
        .and_then(Value::as_f64)
        .filter(|t| *t > 0.0)
        .and_then(|t| Duration::try_from_secs_f64(t / 1000.0).ok())
}

fn to_millis(d: Duration) -> Value {
    let ms = d.as_secs_f64() * 1000.0;
    if ms.fract() == 0.0 {
        json!(d.as_millis() as u64)
    } else {
        json!(ms)
    }
}

fn to_secs(d: Duration) -> Value {
    if d.subsec_nanos() == 0 {
        json!(d.as_secs())
    } else {
        json!(d.as_secs_f64())
    }
}
