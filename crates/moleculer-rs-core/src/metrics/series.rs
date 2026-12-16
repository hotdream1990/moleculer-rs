// Ported from moleculerjs/moleculer src/metrics/types/{counter,gauge,histogram,info}.js

use super::rate::Rate;
use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant},
};

/// Quantile samples older than this are dropped.
const WINDOW: Duration = Duration::from_secs(60);
/// Upper bound of kept quantile samples.
const MAX_SAMPLES: usize = 4096;

/// Values of one label set of a metric.
pub struct Series {
    labels: Vec<(String, String)>,
    data: Data,
    rate: Option<Rate>,
}

enum Data {
    Value(AtomicU64),
    Info(Mutex<String>),
    Histogram(Histogram),
}

struct Histogram {
    bounds: Arc<[f64]>,
    buckets: Box<[AtomicU64]>,
    count: AtomicU64,
    sum: AtomicU64,
    quantiles: Arc<[f64]>,
    window: Mutex<VecDeque<(Instant, f64)>>,
}

/// Point-in-time value of a [`Series`].
#[derive(Debug, Clone, PartialEq)]
pub enum SeriesValue {
    /// Counter or gauge value.
    Value(f64),
    /// Info metric value.
    Info(String),
    /// Histogram state.
    Histogram(HistogramSnapshot),
}

/// Point-in-time state of a histogram.
#[derive(Debug, Clone, PartialEq)]
pub struct HistogramSnapshot {
    /// Cumulative count per upper bound.
    pub buckets: Vec<(f64, u64)>,
    /// Number of observations.
    pub count: u64,
    /// Sum of observations.
    pub sum: f64,
    /// Statistics over the last minute; `Some` when the metric has quantiles.
    pub quantiles: Option<Quantiles>,
}

/// Sliding window statistics of a histogram.
#[derive(Debug, Clone, PartialEq)]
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
    pub(super) fn value(labels: Vec<(String, String)>, rate: bool) -> Self {
        Self::new(labels, Data::Value(AtomicU64::new(0f64.to_bits())), rate)
    }

    pub(super) fn info(labels: Vec<(String, String)>) -> Self {
        Self::new(labels, Data::Info(Mutex::default()), false)
    }

    pub(super) fn histogram(
        labels: Vec<(String, String)>,
        bounds: Arc<[f64]>,
        quantiles: Arc<[f64]>,
        rate: bool,
    ) -> Self {
        let buckets = bounds.iter().map(|_| AtomicU64::new(0)).collect();
        let histogram = Histogram {
            bounds,
            buckets,
            count: AtomicU64::new(0),
            sum: AtomicU64::new(0f64.to_bits()),
            quantiles,
            window: Mutex::default(),
        };
        Self::new(labels, Data::Histogram(histogram), rate)
    }

    fn new(labels: Vec<(String, String)>, data: Data, rate: bool) -> Self {
        let rate = rate.then(Rate::new);
        Self { labels, data, rate }
    }

    /// Smoothed change per minute of a counter, gauge or histogram count, for metrics defined
    /// with [`rate`](super::MetricOptions::rate). `None` while it is zero.
    pub fn rate(&self) -> Option<f64> {
        let value = match &self.data {
            Data::Value(cell) => f64::from_bits(cell.load(Relaxed)),
            Data::Histogram(h) => h.count.load(Relaxed) as f64,
            Data::Info(_) => return None,
        };
        self.rate.as_ref()?.get(value)
    }

    /// Label names and values of this series.
    pub fn labels(&self) -> &[(String, String)] {
        &self.labels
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
            *lock(cell) = value.into();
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
        if !h.quantiles.is_empty() {
            let now = Instant::now();
            let mut window = lock(&h.window);
            expire(&mut window, now);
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

fn expire(window: &mut VecDeque<(Instant, f64)>, now: Instant) {
    while window
        .front()
        .is_some_and(|(at, _)| now.duration_since(*at) > WINDOW)
    {
        window.pop_front();
    }
}

impl Histogram {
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
            quantiles: (!self.quantiles.is_empty()).then(|| self.quantiles()),
        }
    }

    fn quantiles(&self) -> Quantiles {
        let mut samples = {
            let mut window = lock(&self.window);
            expire(&mut window, Instant::now());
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
