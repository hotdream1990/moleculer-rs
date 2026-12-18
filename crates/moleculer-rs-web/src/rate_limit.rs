// Ported from moleculer-web src/memory-store.js and the rate limiter of `aliasHandler`.

use std::{
    collections::HashMap,
    future::Future,
    pin::Pin,
    sync::{Arc, Mutex},
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use base64::{Engine, engine::general_purpose::STANDARD};
use hyper::HeaderMap;
use moleculer_rs_core::Error;
use sha1::{Digest, Sha1};

use crate::{
    errors::rate_limit_exceeded,
    request::default_key,
    response::set_header,
    settings::{RateLimit, Request},
};

/// Longest key a [`MemoryStore`] keeps as it is.
const MAX_KEY: usize = 128;

/// The future of a [`RateLimitStore`] call.
pub type StoreFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Counters of a rate limit, like the store classes of moleculer-web (`RateLimitStores`). Set a
/// custom one with [`RateLimit::store`], e.g. to share the counters of several gateways.
pub trait RateLimitStore: Send + Sync {
    /// Counts a hit of `key` in the current window and returns its count.
    fn inc<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<u64, Error>>;

    /// Forgets all counters; the window starts over.
    fn reset(&self) -> StoreFuture<'_, Result<(), Error>>;

    /// When the current window ends, as epoch milliseconds (`store.resetTime`); sent as
    /// `X-Rate-Limit-Reset`.
    fn reset_time(&self) -> u64;
}

/// Makes the store of a route from the window of its rate limit (moleculer-web's `StoreFactory`).
pub type StoreFactory = Arc<dyn Fn(Duration) -> Arc<dyn RateLimitStore> + Send + Sync>;

/// The default store: counts per key in memory; every window the counts start over.
pub struct MemoryStore {
    window: Duration,
    state: Mutex<State>,
}

struct State {
    next_reset: Instant,
    reset_ms: u128,
    hits: HashMap<String, u64>,
}

impl MemoryStore {
    /// A store whose counters start over every `window`.
    pub fn new(window: Duration) -> Self {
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

    fn lock(&self) -> std::sync::MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn roll(&self, s: &mut State) {
        let now = Instant::now();
        if now >= s.next_reset {
            s.hits.clear();
            while s.next_reset <= now {
                s.next_reset += self.window.max(Duration::from_millis(1));
                s.reset_ms += self.window.as_millis().max(1);
            }
        }
    }
}

impl RateLimitStore for MemoryStore {
    fn inc<'a>(&'a self, key: &'a str) -> StoreFuture<'a, Result<u64, Error>> {
        let mut s = self.lock();
        self.roll(&mut s);
        // The key can be a header of the client: a long one is kept as its hash.
        let key = match key.len() > MAX_KEY {
            true => STANDARD.encode(Sha1::digest(key.as_bytes())),
            false => key.to_owned(),
        };
        let count = s.hits.entry(key).or_insert(0);
        *count += 1;
        let count = *count;
        Box::pin(std::future::ready(Ok(count)))
    }

    fn reset(&self) -> StoreFuture<'_, Result<(), Error>> {
        let mut s = self.lock();
        s.hits.clear();
        s.next_reset = Instant::now() + self.window;
        s.reset_ms = epoch_ms() + self.window.as_millis();
        Box::pin(std::future::ready(Ok(())))
    }

    fn reset_time(&self) -> u64 {
        let mut s = self.lock();
        self.roll(&mut s);
        s.reset_ms as u64
    }
}

/// A route's limit with its store.
pub(crate) struct Limiter {
    pub opts: RateLimit,
    pub store: Arc<dyn RateLimitStore>,
}

impl Limiter {
    pub(crate) fn new(opts: RateLimit) -> Self {
        let store = match &opts.store {
            Some(factory) => factory(opts.window),
            None => Arc::new(MemoryStore::new(opts.window)),
        };
        Self { opts, store }
    }

    /// Counts the request; fails with `RateLimitExceeded` over the limit.
    pub(crate) async fn hit(&self, req: &Request, out: &mut HeaderMap) -> Result<(), Error> {
        let key = match &self.opts.key {
            Some(key) => key(req),
            None => default_key(req, self.opts.trust_forwarded_for),
        };
        let Some(key) = key.filter(|k| !k.is_empty()) else {
            return Ok(());
        };
        let count = self.store.inc(&key).await?;
        let remaining = self.opts.limit as i64 - count as i64;
        if self.opts.headers {
            set_header(out, "X-Rate-Limit-Limit", &self.opts.limit.into());
            set_header(out, "X-Rate-Limit-Remaining", &remaining.max(0).into());
            set_header(out, "X-Rate-Limit-Reset", &self.store.reset_time().into());
        }
        match remaining < 0 {
            true => Err(rate_limit_exceeded()),
            false => Ok(()),
        }
    }
}

fn epoch_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}
