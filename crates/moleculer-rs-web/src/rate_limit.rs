// Ported from moleculer-web src/memory-store.js and the rate limiter of `aliasHandler`.

use std::{
    collections::HashMap,
    sync::Mutex,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use crate::settings::RateLimit;

/// Counts hits per key; every window the counts start over.
pub(crate) struct MemoryStore {
    window: Duration,
    state: Mutex<State>,
}

struct State {
    next_reset: Instant,
    reset_ms: u128,
    hits: HashMap<String, u64>,
}

impl MemoryStore {
    pub(crate) fn new(window: Duration) -> Self {
        let state = State {
            next_reset: Instant::now() + window,
            reset_ms: epoch_ms() + window.as_millis(),
            hits: HashMap::new(),
        };
        Self {
            window,
            state: Mutex::new(state),
        }
    }

    /// Counts a hit; returns the count and the epoch millis the window ends at.
    pub(crate) fn inc(&self, key: &str) -> (u64, u128) {
        let mut s = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let now = Instant::now();
        if now >= s.next_reset {
            s.hits.clear();
            while s.next_reset <= now {
                s.next_reset += self.window.max(Duration::from_millis(1));
                s.reset_ms += self.window.as_millis().max(1);
            }
        }
        let count = s.hits.entry(key.to_owned()).or_insert(0);
        *count += 1;
        (*count, s.reset_ms)
    }
}

/// A route's limit with its store.
pub(crate) struct Limiter {
    pub opts: RateLimit,
    pub store: MemoryStore,
}

impl Limiter {
    pub(crate) fn new(opts: RateLimit) -> Self {
        let store = MemoryStore::new(opts.window);
        Self { opts, store }
    }
}

fn epoch_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}
