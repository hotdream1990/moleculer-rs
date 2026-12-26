// Ported from moleculerjs/moleculer src/cachers/memory.js and memory-lru.js

use std::{
    collections::{BTreeMap, HashMap},
    future::ready,
    sync::{Arc, Mutex, OnceLock},
    time::{Duration, Instant},
};

use serde_json::Value;

use super::{Cacher, Keygen, Unlock, lock::KeyLock};
use crate::{
    BoxFuture, Result,
    metrics::{CacherMetrics, CacherTimer},
    pattern::matches,
};

/// Expired entries are swept from the map after this many writes, or as many as there are
/// entries if that is more, so a sweep costs a constant per write.
const SWEEP_EVERY: u64 = 256;

struct Entry {
    /// Shared, so a read copies it outside the lock.
    value: Arc<Value>,
    ttl: Option<Duration>,
    expire: Option<Instant>,
    tick: u64,
}

#[derive(Default)]
struct Inner {
    map: HashMap<String, Entry>,
    /// Entries by last use, oldest first. Kept only when `max` is set.
    order: BTreeMap<u64, String>,
    tick: u64,
    /// Writes since the last sweep.
    writes: u64,
    /// Whether an entry with an expiry was ever stored; there is nothing to sweep otherwise.
    expiring: bool,
}

/// Entries with TTL and optional LRU eviction.
struct Store {
    inner: Mutex<Inner>,
    max: Option<usize>,
    ttl: Option<Duration>,
    /// Reading an entry restarts its TTL.
    refresh: bool,
    locks: Arc<KeyLock>,
    metrics: OnceLock<CacherMetrics>,
}

impl Store {
    fn new(max: Option<usize>, ttl: Option<Duration>, refresh: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::default(),
            max,
            ttl,
            refresh,
            locks: Arc::default(),
            metrics: OnceLock::new(),
        })
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn get(&self, key: &str) -> Option<Value> {
        let Some(metrics) = self.metrics.get() else {
            return self.lookup(key).0.map(|(value, _)| Value::clone(&value));
        };
        let timer = metrics.get();
        let (hit, expired) = self.lookup(key);
        // Moleculer's memory cacher counts an expired entry as found, the LRU one does not
        if hit.is_some() || (expired && self.max.is_none()) {
            metrics.found();
        }
        if expired && self.max.is_none() {
            metrics.expired(1);
        }
        timer.end();
        hit.map(|(value, _)| Value::clone(&value))
    }

    /// The value and its remaining time, measured before a TTL refresh. Not counted.
    fn get_with_ttl(&self, key: &str) -> Option<(Value, Option<Duration>)> {
        let (value, left) = self.lookup(key).0?;
        Some((Value::clone(&value), left))
    }

    /// The entry, and whether it was found expired (and removed).
    #[allow(clippy::type_complexity)]
    fn lookup(&self, key: &str) -> (Option<(Arc<Value>, Option<Duration>)>, bool) {
        let mut guard = self.lock();
        let inner = &mut *guard;
        let Some(entry) = inner.map.get_mut(key) else {
            return (None, false);
        };
        let now = Instant::now();
        if entry.expire.is_some_and(|e| e <= now) {
            inner.order.remove(&entry.tick);
            inner.map.remove(key);
            return (None, true);
        }
        let left = entry.expire.map(|e| e - now);
        if self.refresh
            && let Some(ttl) = entry.ttl
        {
            entry.expire = now.checked_add(ttl);
        }
        if self.max.is_some() {
            inner.order.remove(&entry.tick);
            inner.tick += 1;
            entry.tick = inner.tick;
            inner.order.insert(entry.tick, key.to_string());
        }
        (Some((Arc::clone(&entry.value), left)), false)
    }

    fn set(&self, key: &str, value: Value, ttl: Option<Duration>) {
        let timer = self.metrics.get().map(|m| m.set());
        self.insert(key, value, ttl);
        if let Some(timer) = timer {
            timer.end();
        }
    }

    fn insert(&self, key: &str, value: Value, ttl: Option<Duration>) {
        let ttl = ttl.or(self.ttl).filter(|t| !t.is_zero());
        let mut guard = self.lock();
        let inner = &mut *guard;
        inner.tick += 1;
        inner.writes += 1;
        inner.expiring |= ttl.is_some();
        let entry = Entry {
            value: Arc::new(value),
            ttl,
            // A TTL too long for `Instant` (`Duration::MAX`) is no expiry.
            expire: ttl.and_then(|t| Instant::now().checked_add(t)),
            tick: inner.tick,
        };
        if let Some(old) = inner.map.insert(key.to_string(), entry) {
            inner.order.remove(&old.tick);
        }
        if let Some(max) = self.max {
            inner.order.insert(inner.tick, key.to_string());
            while inner.map.len() > max {
                let Some((_, oldest)) = inner.order.pop_first() else {
                    break;
                };
                inner.map.remove(&oldest);
            }
        }
        if inner.expiring && inner.writes >= SWEEP_EVERY.max(inner.map.len() as u64) {
            inner.writes = 0;
            let now = Instant::now();
            let expired: Vec<_> = (inner.map.iter())
                .filter(|(_, e)| e.expire.is_some_and(|x| x <= now))
                .map(|(k, e)| (k.clone(), e.tick))
                .collect();
            if self.max.is_none()
                && let Some(metrics) = self.metrics.get()
            {
                metrics.expired(expired.len());
            }
            for (key, tick) in expired {
                inner.map.remove(&key);
                inner.order.remove(&tick);
            }
        }
    }

    fn remove_keys(&self, timer: Option<CacherTimer>, keys: &[&str]) {
        let mut guard = self.lock();
        let Inner { map, order, .. } = &mut *guard;
        for key in keys {
            if let Some(entry) = map.remove(*key) {
                order.remove(&entry.tick);
            }
        }
        drop(guard);
        if let Some(timer) = timer {
            timer.end();
        }
    }

    fn remove_where(&self, timer: Option<CacherTimer>, mut hit: impl FnMut(&str) -> bool) {
        let mut guard = self.lock();
        let inner = &mut *guard;
        let Inner { map, order, .. } = inner;
        map.retain(|key, entry| {
            let remove = hit(key);
            if remove {
                order.remove(&entry.tick);
            }
            !remove
        });
        if let Some(timer) = timer {
            timer.end();
        }
    }
}

macro_rules! memory_cacher {
    ($name:ident) => {
        impl $name {
            /// Sets the default time to live. Default: no expiry.
            pub fn ttl(mut self, ttl: Duration) -> Self {
                self.store = self.rebuild(Some(ttl));
                self
            }

            /// Replaces the default key generator of every action.
            pub fn keygen(mut self, keygen: Keygen) -> Self {
                self.keygen = Some(keygen);
                self
            }

            /// Cuts keys longer than this and ends them with a hash. See [`Cacher::max_params_length`].
            pub fn max_params_length(mut self, len: usize) -> Self {
                self.max_params_length = Some(len);
                self
            }
        }

        impl Cacher for $name {
            fn max_params_length(&self) -> Option<usize> {
                self.max_params_length
            }

            fn keygen(&self) -> Option<Keygen> {
                self.keygen.clone()
            }

            fn set_metrics(&self, metrics: CacherMetrics) {
                let _ = self.store.metrics.set(metrics);
            }

            // `$transporter.connected` may follow missed `cache.clean` events
            fn clean_on_connect(&self) -> bool {
                true
            }

            fn get(&self, key: &str) -> BoxFuture<Result<Option<Value>>> {
                Box::pin(ready(Ok(self.store.get(key))))
            }

            fn get_with_ttl(
                &self,
                key: &str,
            ) -> BoxFuture<Result<(Option<Value>, Option<Duration>)>> {
                let got = self.store.get_with_ttl(key);
                Box::pin(ready(Ok(match got {
                    Some((value, ttl)) => (Some(value), ttl),
                    None => (None, None),
                })))
            }

            // The lock TTL is ignored, as in Moleculer's memory cacher.
            fn lock(&self, key: &str, _ttl: Option<Duration>) -> BoxFuture<Result<Unlock>> {
                let (locks, key) = (self.store.locks.clone(), key.to_string());
                Box::pin(async move {
                    let held = locks.acquire(&key, false).await;
                    held.ok_or_else(|| crate::Error::server("Cache lock was dropped"))
                })
            }

            fn try_lock(&self, key: &str, _ttl: Option<Duration>) -> BoxFuture<Result<Unlock>> {
                let (locks, key) = (self.store.locks.clone(), key.to_string());
                Box::pin(async move {
                    let held = locks.acquire(&key, true).await;
                    held.ok_or_else(|| crate::Error::server("Locked."))
                })
            }

            fn set(&self, key: &str, value: Value, ttl: Option<Duration>) -> BoxFuture<Result<()>> {
                self.store.set(key, value, ttl);
                Box::pin(ready(Ok(())))
            }

            fn del(&self, keys: &[&str]) -> BoxFuture<Result<()>> {
                let timer = self.store.metrics.get().map(|m| m.del());
                self.store.remove_keys(timer, keys);
                Box::pin(ready(Ok(())))
            }

            fn clean(&self, patterns: &[&str]) -> BoxFuture<Result<()>> {
                let timer = self.store.metrics.get().map(|m| m.clean());
                self.store
                    .remove_where(timer, |key| patterns.iter().any(|p| matches(key, p)));
                Box::pin(ready(Ok(())))
            }
        }
    };
}

/// Cache in process memory, with optional TTL.
pub struct MemoryCacher {
    store: Arc<Store>,
    max_params_length: Option<usize>,
    keygen: Option<Keygen>,
}

impl Default for MemoryCacher {
    fn default() -> Self {
        Self::new()
    }
}

impl MemoryCacher {
    /// Creates an empty cache.
    pub fn new() -> Self {
        Self {
            store: Store::new(None, None, false),
            max_params_length: None,
            keygen: None,
        }
    }

    fn rebuild(&self, ttl: Option<Duration>) -> Arc<Store> {
        Store::new(None, ttl, false)
    }
}

impl std::fmt::Debug for MemoryCacher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryCacher")
            .field("max", &self.store.max)
            .field("ttl", &self.store.ttl)
            .finish_non_exhaustive()
    }
}

memory_cacher!(MemoryCacher);

/// Cache in process memory that drops the least recently used entries beyond `max`.
/// With a TTL, reading an entry restarts it.
pub struct MemoryLruCacher {
    store: Arc<Store>,
    max_params_length: Option<usize>,
    keygen: Option<Keygen>,
}

impl Default for MemoryLruCacher {
    /// Keeps up to 1000 entries.
    fn default() -> Self {
        Self::new(1000)
    }
}

impl MemoryLruCacher {
    /// Creates an empty cache of up to `max` entries.
    pub fn new(max: usize) -> Self {
        Self {
            store: Store::new(Some(max.max(1)), None, false),
            max_params_length: None,
            keygen: None,
        }
    }

    fn rebuild(&self, ttl: Option<Duration>) -> Arc<Store> {
        Store::new(self.store.max, ttl, true)
    }
}

impl std::fmt::Debug for MemoryLruCacher {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MemoryLruCacher")
            .field("max", &self.store.max)
            .field("ttl", &self.store.ttl)
            .finish_non_exhaustive()
    }
}

memory_cacher!(MemoryLruCacher);
