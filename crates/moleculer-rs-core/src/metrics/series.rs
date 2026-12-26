// Ported from moleculerjs/moleculer src/metrics/types/{counter,gauge,histogram,info}.js

use super::{label::LabelValue, rate::Rate};
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// Upper bound of kept quantile samples.
const MAX_SAMPLES: usize = 4096;

/// Values of one label set of a metric.
pub struct Series {
    labels: Labels,
    data: Data,
    rate: Option<Rate>,
}

type Labels = Vec<(String, LabelValue<'static>)>;

enum Data {
    Value(AtomicU64),
    Info(Mutex<Option<String>>),
    Histogram(Histogram),
}

struct Histogram {
    bounds: Arc<[f64]>,
    buckets: Box<[AtomicU64]>,
    count: AtomicU64,
    sum: AtomicU64,
    /// Bits of the last observed value; NaN while there is none.
    last: AtomicU64,
    quantiles: Arc<[f64]>,
    /// Quantile samples older than this are dropped.
    max_age: Duration,
    window: Mutex<VecDeque<(Instant, f64)>>,
}

/// Point-in-time value of a [`Series`].
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum SeriesValue {
    /// Counter or gauge value.
    Value(f64),
    /// Info metric value; `None` after a reset.
    Info(Option<String>),
    /// Histogram state.
    Histogram(HistogramSnapshot),
}

/// Point-in-time state of a histogram.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct HistogramSnapshot {
    /// Cumulative count per upper bound.
    pub buckets: Vec<(f64, u64)>,
    /// Number of observations.
    pub count: u64,
    /// Sum of observations.
    pub sum: f64,
    /// The last observation; `None` after a reset.
    pub last_value: Option<f64>,
    /// Statistics over the max age window, of its last 4,096 observations at most; `Some` when
    /// the metric has quantiles.
    pub quantiles: Option<Quantiles>,
}

/// Sliding window statistics of a histogram: of the observations younger than the max age, and
/// of the last 4,096 of them when there are more.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub struct Quantiles {
    /// Smallest sample.
    pub min: Option<f64>,
    /// Mean of the samples.
    pub mean: Option<f64>,
    /// Sample variance.
    pub variance: Option<f64>,
    /// Standard deviation.
    pub std_dev: Option<f64>,
    /// Largest sample.
    pub max: Option<f64>,
    /// Value per requested quantile.
    pub values: Vec<(f64, Option<f64>)>,
}

fn add(cell: &AtomicU64, delta: f64) {
    let mut bits = cell.load(Relaxed);
    while let Err(actual) = cell.compare_exchange_weak(
        bits,
        (f64::from_bits(bits) + delta).to_bits(),
        Relaxed,
        Relaxed,
    ) {
        bits = actual;
    }
}

fn lock<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

impl Series {
    pub(super) fn value(labels: Labels, rate: bool) -> Self {
        Self::new(labels, Data::Value(AtomicU64::new(0f64.to_bits())), rate)
    }

    pub(super) fn info(labels: Labels) -> Self {
        Self::new(labels, Data::Info(Mutex::default()), false)
    }

    pub(super) fn histogram(
        labels: Labels,
        bounds: Arc<[f64]>,
        quantiles: Arc<[f64]>,
        max_age: Duration,
        rate: bool,
    ) -> Self {
        let buckets = bounds.iter().map(|_| AtomicU64::new(0)).collect();
        let histogram = Histogram {
            bounds,
            buckets,
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0f64.to_bits()),
            last: AtomicU64::new(f64::NAN.to_bits()),
            quantiles,
            max_age,
            window: Mutex::default(),
        };
        Self::new(labels, Data::Histogram(histogram), rate)
    }

    fn new(labels: Labels, data: Data, rate: bool) -> Self {
        let rate = rate.then(Rate::new);
        Self { labels, data, rate }
    }

    /// Smoothed change per minute of a counter, gauge or histogram count, for metrics defined
    /// with [`rate`](super::MetricOptions::rate); zero while nothing changes. `None` when off.
    pub fn rate(&self) -> Option<f64> {
        let value = match &self.data {
            Data::Value(cell) => f64::from_bits(cell.load(Relaxed)),
            Data::Histogram(h) => h.count.load(Relaxed) as f64,
            Data::Info(_) => return None,
        };
        Some(self.rate.as_ref()?.get(value))
    }

    /// Label names and values of this series.
    pub fn labels(&self) -> &[(String, LabelValue<'static>)] {
        &self.labels
    }

    /// Back to the start: zero for counters and gauges, no observations for histograms, no
    /// value for info metrics.
    pub fn reset(&self) {
        match &self.data {
            Data::Value(cell) => cell.store(0f64.to_bits(), Relaxed),
            Data::Info(cell) => *lock(cell) = None,
            Data::Histogram(h) => h.reset(),
        }
        if let Some(rate) = &self.rate {
            rate.reset();
        }
    }

    /// Adds to a counter or gauge value; use a negative delta to decrease a gauge.
    pub fn add(&self, delta: f64) {
        if let Data::Value(cell) = &self.data {
            add(cell, delta);
        }
    }

    /// Sets a gauge value.
    pub fn set(&self, value: f64) {
        if let Data::Value(cell) = &self.data {
            cell.store(value.to_bits(), Relaxed);
        }
    }

    /// Sets the value of an info metric.
    pub fn set_info(&self, value: impl Into<String>) {
        if let Data::Info(cell) = &self.data {
            *lock(cell) = Some(value.into());
        }
    }

    /// Records a histogram observation.
    pub fn observe(&self, value: f64) {
        let Data::Histogram(h) = &self.data else {
            return;
        };
        for (bound, bucket) in h.bounds.iter().zip(&h.buckets) {
            if value <= *bound {
                bucket.fetch_add(1, Relaxed);
            }
        }
        h.count.fetch_add(1, Relaxed);
        add(&h.sum, value);
        h.last.store(value.to_bits(), Relaxed);
        if !h.quantiles.is_empty() {
            let now = Instant::now();
            let mut window = lock(&h.window);
            expire(&mut window, now, h.max_age);
            if window.len() == MAX_SAMPLES {
                window.pop_front();
            }
            window.push_back((now, value));
        }
    }

    /// Current state.
    pub fn snapshot(&self) -> SeriesValue {
        match &self.data {
            Data::Value(cell) => SeriesValue::Value(f64::from_bits(cell.load(Relaxed))),
            Data::Info(cell) => SeriesValue::Info(lock(cell).clone()),
            Data::Histogram(h) => SeriesValue::Histogram(h.snapshot()),
        }
    }
}

fn expire(window: &mut VecDeque<(Instant, f64)>, now: Instant, max_age: Duration) {
    while window
        .front()
        .is_some_and(|(at, _)| now.duration_since(*at) > max_age)
    {
        window.pop_front();
    }
}

impl Histogram {
    fn reset(&self) {
        self.buckets.iter().for_each(|b| b.store(0, Relaxed));
        self.count.store(0, Relaxed);
        self.sum.store(0f64.to_bits(), Relaxed);
        self.last.store(f64::NAN.to_bits(), Relaxed);
        lock(&self.window).clear();
    }

    fn snapshot(&self) -> HistogramSnapshot {
        HistogramSnapshot {
            buckets: self
                .bounds
                .iter()
                .zip(&self.buckets)
                .map(|(b, c)| (*b, c.load(Relaxed)))
                .collect(),
            count: self.count.load(Relaxed),
            sum: f64::from_bits(self.sum.load(Relaxed)),
            last_value: Some(f64::from_bits(self.last.load(Relaxed))).filter(|v| !v.is_nan()),
            quantiles: (!self.quantiles.is_empty()).then(|| self.quantiles()),
        }
    }

    fn quantiles(&self) -> Quantiles {
        let mut samples = {
            let mut window = lock(&self.window);
            expire(&mut window, Instant::now(), self.max_age);
            window.iter().map(|(_, v)| *v).collect::<Vec<_>>()
        };
        samples.sort_by(f64::total_cmp);
        let n = samples.len();
        let mean = (n > 0).then(|| samples.iter().sum::<f64>() / n as f64);
        let variance = mean
            .filter(|_| n > 1)
            .map(|m| samples.iter().map(|s| (s - m).powi(2)).sum::<f64>() / (n - 1) as f64);
        Quantiles {
            min: samples.first().copied(),
            mean,
            variance,
            std_dev: variance.filter(|v| *v != 0.0).map(f64::sqrt),
            max: samples.last().copied(),
            values: self
                .quantiles
                .iter()
                .map(|q| {
                    let idx = (q * n as f64).ceil() as usize;
                    (*q, idx.checked_sub(1).and_then(|i| samples.get(i)).copied())
                })
                .collect(),
        }
    }
}
