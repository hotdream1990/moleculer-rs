// Ported from moleculerjs/moleculer src/lock.js and the `lock` option of src/cachers/base.js

use std::{
    collections::{HashMap, VecDeque},
    sync::{Arc, Mutex},
    time::Duration,
};

use tokio::sync::oneshot;

/// Default lock time to live, as in the Moleculer docs.
pub(crate) const DEFAULT_LOCK_TTL: Duration = Duration::from_secs(15);

/// Cache stampede protection of an action, the `lock` option of Moleculer.
///
/// `#[non_exhaustive]`: build it with `LockOptions::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
pub struct LockOptions {
    /// The lock is skipped when `false`.
    pub enabled: bool,
    /// A distributed cacher (Redis) expires the lock after this long, and a call waits for it
    /// no longer. The memory cachers ignore it, as Moleculer's do: the lock is held until the
    /// call that took it ends. A background refresh (`stale_time`) is cancelled after this long
    /// with any cacher, and the cached entry stays. Default: 15 seconds. In `INFO` it is
    /// milliseconds (`lock.ttl: 15000`), as Moleculer reads it.
    pub ttl: Option<Duration>,
    /// A cached entry with less time left than this is refreshed in the background.
    /// Needs a cacher that knows the remaining TTL. In `INFO` it is seconds (`staleTime`).
    pub stale_time: Option<Duration>,
}

impl Default for LockOptions {
    fn default() -> Self {
        Self {
            enabled: true,
            ttl: None,
            stale_time: None,
        }
    }
}

impl LockOptions {
    /// Turns the lock on or off. Default: on.
    pub fn enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// Sets the time to live of the lock, see [`ttl`](field@Self::ttl). Default: 15 seconds.
    pub fn ttl(mut self, ttl: Duration) -> Self {
        self.ttl = Some(ttl);
        self
    }

    /// Sets the time left below which a cached entry is refreshed in the background. Default:
    /// none, entries are not refreshed early.
    pub fn stale_time(mut self, stale_time: Duration) -> Self {
        self.stale_time = Some(stale_time);
        self
    }
}

/// Held lock; it is released when this value is dropped.
pub struct Unlock(Option<Box<dyn FnOnce() + Send>>);

impl Unlock {
    /// Runs `release` once, on drop.
    pub fn new(release: impl FnOnce() + Send + 'static) -> Self {
        Self(Some(Box::new(release)))
    }

    /// A lock that holds nothing.
    pub fn none() -> Self {
        Self(None)
    }
}

impl Drop for Unlock {
    fn drop(&mut self) {
        if let Some(release) = self.0.take() {
            release();
        }
    }
}

/// A waiter for a lock. If its future is dropped after the lock was handed over but before it
/// ran, the lock goes to the next waiter instead of staying held for ever.
struct Waiting<'a> {
    rx: Option<oneshot::Receiver<()>>,
    locks: &'a Arc<KeyLock>,
    key: &'a str,
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        let Some(mut rx) = self.rx.take() else {
            return;
        };
        rx.close();
        if rx.try_recv().is_ok() {
            self.locks.release(self.key);
        }
    }
}

/// In-process lock by key. Waiters are served in order, like the JS `Lock`.
#[derive(Default)]
pub(crate) struct KeyLock {
    locked: Mutex<HashMap<String, VecDeque<oneshot::Sender<()>>>>,
}

impl KeyLock {
    fn map(&self) -> std::sync::MutexGuard<'_, HashMap<String, VecDeque<oneshot::Sender<()>>>> {
        self.locked.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Takes the lock, waiting for its turn. `None` from `try_only` means it is held.
    pub(crate) async fn acquire(self: &Arc<Self>, key: &str, try_only: bool) -> Option<Unlock> {
        let wait = {
            let mut map = self.map();
            match map.get_mut(key) {
                None => {
                    map.insert(key.to_string(), VecDeque::new());
                    None
                }
                Some(_) if try_only => return None,
                Some(queue) => {
                    let (tx, rx) = oneshot::channel();
                    queue.push_back(tx);
                    Some(rx)
                }
            }
        };
        if let Some(rx) = wait {
            // the releasing side hands the lock over before it signals
            let mut waiting = Waiting {
                rx: Some(rx),
                locks: self,
                key,
            };
            let handed = waiting.rx.as_mut()?.await;
            waiting.rx = None;
            handed.ok()?;
        }
        let (this, key) = (self.clone(), key.to_string());
        Some(Unlock::new(move || this.release(&key)))
    }

    fn release(&self, key: &str) {
        let mut map = self.map();
        let Some(queue) = map.get_mut(key) else {
            return;
        };
        // a waiter that gave up is skipped
        while let Some(next) = queue.pop_front() {
            if next.send(()).is_ok() {
                return;
            }
        }
        map.remove(key);
    }
}
