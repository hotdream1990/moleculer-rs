// Series handles found once per label set, so a run costs a hash lookup instead of building and
// searching the series key of four metrics.

use std::{
    collections::HashMap,
    sync::{Arc, OnceLock, RwLock},
};

use super::{LabelValue, Metric, Series};

/// Most values a [`Cache`] keeps; names past it are made again on every use.
const MAX_CACHED: usize = 1_000;
/// Most callers kept per handler, below `MAX_CACHED` because every event name has its own.
const MAX_CACHED_CALLERS: usize = 100;

/// Values by name, made on first use. Names may come from other nodes (a caller), so the
/// map keeps the std hasher and holds a bounded number of them.
pub(super) struct Cache<V> {
    cap: usize,
    map: RwLock<HashMap<Arc<str>, V>>,
}

impl<V> Default for Cache<V> {
    fn default() -> Self {
        Self::with_cap(MAX_CACHED)
    }
}

impl<V> Cache<V> {
    fn with_cap(cap: usize) -> Self {
        Self {
            cap,
            map: RwLock::default(),
        }
    }

    /// Runs `with` on the value of `key`, made by `make` the first time.
    pub fn get<R>(&self, key: &str, make: impl FnOnce() -> V, with: impl FnOnce(&V) -> R) -> R {
        if let Some(value) = self.map.read().unwrap_or_else(|e| e.into_inner()).get(key) {
            return with(value);
        }
        let made = make();
        let mut map = self.map.write().unwrap_or_else(|e| e.into_inner());
        if map.len() >= self.cap && !map.contains_key(key) {
            drop(map);
            return with(&made);
        }
        with(map.entry(key.into()).or_insert(made))
    }
}

/// The series a request or event run touches for one label set.
pub(super) struct Runs {
    total: Arc<Series>,
    active: Arc<Series>,
    time: Arc<Series>,
}

impl Runs {
    /// The series of the total, active and time metrics, in that order.
    pub fn find([total, active, time]: [&Metric; 3], labels: &[(&str, LabelValue<'_>)]) -> Self {
        Self {
            total: total.series_with(labels),
            active: active.series_with(labels),
            time: time.series_with(labels),
        }
    }

    /// Counts the run and returns the series that follow it: active and time.
    fn begin(&self) -> (Arc<Series>, Arc<Series>) {
        self.total.add(1.0);
        (self.active.clone(), self.time.clone())
    }
}

/// The runs of one handler by caller; `null`, the usual one, has a slot of its own.
pub(super) struct ByCaller {
    none: OnceLock<Runs>,
    named: Cache<Runs>,
}

impl Default for ByCaller {
    fn default() -> Self {
        Self {
            none: OnceLock::new(),
            named: Cache::with_cap(MAX_CACHED_CALLERS),
        }
    }
}

impl ByCaller {
    pub fn begin(
        &self,
        caller: Option<&str>,
        find: impl FnOnce() -> Runs,
    ) -> (Arc<Series>, Arc<Series>) {
        match caller {
            None => self.none.get_or_init(find).begin(),
            Some(caller) => self.named.get(caller, find, Runs::begin),
        }
    }
}

/// Most request levels with a series of their own; deeper ones are looked up.
const LEVELS: usize = 32;

/// The counters of requests by call level.
#[derive(Default)]
pub(super) struct Levels([OnceLock<Arc<Series>>; LEVELS]);

impl Levels {
    pub fn count(&self, metric: &Metric, level: u32) {
        let find = || metric.series_with(&[("level", level.into())]);
        match self.0.get(level as usize) {
            Some(cell) => cell.get_or_init(find).add(1.0),
            None => find().add(1.0),
        }
    }
}
