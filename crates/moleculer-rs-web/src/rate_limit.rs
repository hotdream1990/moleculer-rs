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
use moleculer_rs_core::{Context, Error, json};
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
    pub(crate) window: Duration,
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

/// What a counted hit leaves: the count in the window and when the window ends.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct Usage {
    /// Hits of the key in the window, this one included.
    pub count: u64,
    /// The limit.
    pub limit: u64,
    /// When the window ends, as epoch milliseconds.
    pub reset: u64,
}

impl Usage {
    /// Hits left in the window; 0 when over the limit.
    pub fn remaining(&self) -> u64 {
        self.limit.saturating_sub(self.count)
    }

    /// Whether this hit went over the limit.
    pub fn exceeded(&self) -> bool {
        self.count > self.limit
    }

    /// Seconds until the window ends, at least 1.
    pub fn retry_after(&self) -> u64 {
        (self.reset.saturating_sub(epoch_ms() as u64))
            .div_ceil(1000)
            .max(1)
    }
}

/// A rate limit with its store. The gateway makes one for each limit of a route; an action can
/// make its own to limit by a business key (a user, a tenant) with [`check`](Self::check).
/// Build it once and keep it (in the state of the service): its counters live in it, so one
/// built for each call always counts 1 and never blocks.
pub struct RateLimiter {
    pub(crate) opts: RateLimit,
    store: Arc<dyn RateLimitStore>,
}

impl RateLimiter {
    /// A limiter for `opts`: its window and limit, and its store (in memory when unset).
    pub fn new(opts: RateLimit) -> Self {
        let store = match &opts.store {
            Some(factory) => factory(opts.window),
            None => Arc::new(MemoryStore::new(opts.window)),
        };
        Self { opts, store }
    }

    /// Counts a hit of `key`. The error is a 429 `RateLimitExceeded`, with `retryAfter` in its
    /// data when [`RateLimit::retry_after`] is set.
    pub async fn check(&self, key: &str) -> Result<Usage, Error> {
        let usage = self.usage(key).await?;
        match usage.exceeded() {
            true => Err(self.too_many(&usage)),
            false => Ok(usage),
        }
    }

    async fn usage(&self, key: &str) -> Result<Usage, Error> {
        let count = self.store.inc(key).await?;
        Ok(Usage {
            count,
            limit: self.opts.limit,
            reset: self.store.reset_time(),
        })
    }

    fn too_many(&self, usage: &Usage) -> Error {
        let err = rate_limit_exceeded();
        match self.opts.retry_after {
            true => err.with_data(json!({ "retryAfter": usage.retry_after() })),
            false => err,
        }
    }

    /// Whether the key of this limit needs the context, so it is counted after `authorize`.
    pub(crate) fn after_auth(&self) -> bool {
        self.opts.ctx_key.is_some()
    }

    /// Counts the request; fails with `RateLimitExceeded` over the limit.
    pub(crate) async fn hit(
        &self,
        ctx: &Context,
        req: &Request,
        out: &mut HeaderMap,
    ) -> Result<(), Error> {
        let key = match (&self.opts.ctx_key, &self.opts.key) {
            (Some(key), _) => key(ctx, req),
            (None, Some(key)) => key(req),
            (None, None) => default_key(req, self.opts.trust_forwarded_for),
        };
        let Some(key) = key.filter(|k| !k.is_empty()) else {
            return Ok(());
        };
        let usage = self.usage(&key).await?;
        if self.opts.headers {
            set_header(out, "X-Rate-Limit-Limit", &self.opts.limit.into());
            set_header(out, "X-Rate-Limit-Remaining", &usage.remaining().into());
            set_header(out, "X-Rate-Limit-Reset", &usage.reset.into());
        }
        if !usage.exceeded() {
            return Ok(());
        }
        if self.opts.retry_after {
            set_header(out, "Retry-After", &usage.retry_after().into());
        }
        Err(self.too_many(&usage))
    }
}

/// Counts the request in each limiter. Every limit is counted, even when an earlier one is over;
/// the first error is the one returned, and the `X-Rate-Limit-*` and `Retry-After` headers are
/// those of that limit (or of the last one when none is over), so they agree with the error.
pub(crate) async fn hit_all<'a>(
    limiters: impl Iterator<Item = &'a RateLimiter>,
    ctx: &Context,
    req: &Request,
    out: &mut HeaderMap,
) -> Result<(), Error> {
    let mut limited = Ok(());
    let mut shown = HeaderMap::new();
    for limiter in limiters {
        let mut own = HeaderMap::new();
        let hit = limiter.hit(ctx, req, &mut own).await;
        if limited.is_ok() {
            shown = own;
        }
        limited = limited.and(hit);
    }
    out.extend(shown);
    limited
}

fn epoch_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis())
}
