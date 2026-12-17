// Ported from moleculerjs/moleculer src/cachers/base.js (registerMoleculerMetrics)

use std::{sync::Arc, time::Instant};

use super::{
    DEFAULT_QUANTILES, MetricKind, MetricOptions, MetricRegistry, Series,
    constants::{
        CACHER_CLEAN_TIME, CACHER_CLEAN_TOTAL, CACHER_DEL_TIME, CACHER_DEL_TOTAL,
        CACHER_EXPIRED_TOTAL, CACHER_FOUND_TOTAL, CACHER_GET_TIME, CACHER_GET_TOTAL,
        CACHER_SET_TIME, CACHER_SET_TOTAL,
    },
};

/// Handles of the `moleculer.cacher.*` metrics, for [`Cacher`](crate::Cacher) implementations:
/// count every `get`, `set`, `del` and `clean`, and time them.
#[derive(Clone)]
pub struct CacherMetrics(Arc<Handles>);

struct Handles {
    get: Arc<Series>,
    get_time: Arc<Series>,
    found: Arc<Series>,
    set: Arc<Series>,
    set_time: Arc<Series>,
    del: Arc<Series>,
    del_time: Arc<Series>,
    clean: Arc<Series>,
    clean_time: Arc<Series>,
    expired: Arc<Series>,
}

/// Measures one cache operation; call [`end`](Self::end) when it is done.
#[must_use]
pub struct CacherTimer(Option<(Arc<Series>, Instant)>);

impl CacherTimer {
    /// A timer that records nothing, for caches without metrics.
    pub fn none() -> Self {
        Self(None)
    }

    /// Records the elapsed time in milliseconds.
    pub fn end(self) {
        if let Some((series, start)) = self.0 {
            series.observe(start.elapsed().as_secs_f64() * 1000.0);
        }
    }
}

impl CacherMetrics {
    /// Registers the metrics in `registry`.
    pub fn new(registry: &MetricRegistry) -> Self {
        use MetricKind::*;
        let counter = |name| registry.register(MetricOptions::new(name, Counter).rate());
        let time = |name| {
            let opts = MetricOptions::new(name, Histogram)
                .unit("millisecond")
                .quantiles(&DEFAULT_QUANTILES);
            registry.register(opts)
        };
        let one = |metric: Arc<super::Metric>| metric.series(&[]);
        Self(Arc::new(Handles {
            get: one(counter(CACHER_GET_TOTAL)),
            get_time: one(time(CACHER_GET_TIME)),
            found: one(counter(CACHER_FOUND_TOTAL)),
            set: one(counter(CACHER_SET_TOTAL)),
            set_time: one(time(CACHER_SET_TIME)),
            del: one(counter(CACHER_DEL_TOTAL)),
            del_time: one(time(CACHER_DEL_TIME)),
            clean: one(counter(CACHER_CLEAN_TOTAL)),
            clean_time: one(time(CACHER_CLEAN_TIME)),
            expired: one(counter(CACHER_EXPIRED_TOTAL)),
        }))
    }

    fn timed(total: &Arc<Series>, time: &Arc<Series>) -> CacherTimer {
        total.add(1.0);
        CacherTimer(Some((time.clone(), Instant::now())))
    }

    /// A `get` starts.
    pub fn get(&self) -> CacherTimer {
        Self::timed(&self.0.get, &self.0.get_time)
    }

    /// A `get` found a value (an expired one too, as in Moleculer's memory cacher).
    pub fn found(&self) {
        self.0.found.add(1.0);
    }

    /// A `set` starts.
    pub fn set(&self) -> CacherTimer {
        Self::timed(&self.0.set, &self.0.set_time)
    }

    /// A `del` starts.
    pub fn del(&self) -> CacherTimer {
        Self::timed(&self.0.del, &self.0.del_time)
    }

    /// A `clean` starts.
    pub fn clean(&self) -> CacherTimer {
        Self::timed(&self.0.clean, &self.0.clean_time)
    }

    /// `n` entries were found expired.
    pub fn expired(&self, n: usize) {
        if n > 0 {
            self.0.expired.add(n as f64);
        }
    }
}
