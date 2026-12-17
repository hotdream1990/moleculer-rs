// Ported from moleculerjs/moleculer src/tracing/tracer.js and
// src/tracing/rate-limiter.js

//! Tracing: spans, sampling and exporters.

mod console_exporter;
mod event_exporter;
mod exporter;
mod middleware;
mod options;
mod span;

use std::{
    sync::{
        Arc, Mutex, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use serde_json::{Map, Value};

pub use console_exporter::ConsoleExporter;
pub use event_exporter::{EventExporter, EventExporterOptions, SpanConverter};
pub use exporter::{Exporter, flatten_tags};
pub(crate) use middleware::TracingMiddleware;

/// Call-local key of the `retries` call option, shown in the `options` tag.
pub(crate) const RETRIES_KEY: &str = "$retries";
pub use options::{Fields, HandlerTracing, Sampling, TagFields, Tracing};
pub use span::{Span, SpanData, SpanLog, SpanOptions, SpanService};

use crate::ServiceBroker;

/// Starts spans, decides which traces are sampled and passes spans to the exporters.
/// Cheap to clone.
#[derive(Clone)]
pub struct Tracer(Arc<Inner>);

struct Inner {
    opts: Tracing,
    origin: Instant,
    counter: AtomicU64,
    limiter: Option<Mutex<RateLimiter>>,
    /// Tags from `default_tags_fn`, computed when the broker starts.
    computed_tags: OnceLock<Map<String, Value>>,
    /// The broker's `uid_generator`, taken when it starts.
    uid: OnceLock<crate::builder::UidGenerator>,
}

impl Tracer {
    pub(crate) fn new(mut opts: Tracing) -> Self {
        if opts.stack_trace && !opts.error_fields.iter().any(|f| f == "stack") {
            opts.error_fields.push("stack".into());
        }
        let limiter = opts
            .sampling
            .traces_per_second
            .filter(|n| *n > 0.0)
            .map(|n| Mutex::new(RateLimiter::new(n)));
        Self(Arc::new(Inner {
            opts,
            origin: Instant::now(),
            counter: AtomicU64::new(0),
            limiter,
            computed_tags: OnceLock::new(),
            uid: OnceLock::new(),
        }))
    }

    pub(crate) fn opts(&self) -> &Tracing {
        &self.0.opts
    }

    /// A span ID: from the broker's `uid_generator`, or a random UUID.
    pub(crate) fn uid(&self) -> Arc<str> {
        match self.0.uid.get() {
            Some(generate) => generate().into(),
            None => crate::context::uid(),
        }
    }

    pub(crate) fn init(&self, broker: &ServiceBroker) {
        if let Some(generate) = &broker.0.uid_generator {
            let _ = self.0.uid.set(generate.clone());
        }
        if let Some(tags) = &self.0.opts.default_tags_fn {
            let _ = self.0.computed_tags.set(tags(self));
        }
        for exporter in &self.0.opts.exporters {
            exporter.init(broker);
        }
    }

    pub(crate) fn stop(&self) {
        for exporter in &self.0.opts.exporters {
            exporter.stop();
        }
    }

    pub(crate) fn default_tags(&self) -> Map<String, Value> {
        match &self.0.opts.default_tags_fn {
            Some(_) => self.0.computed_tags.get().cloned().unwrap_or_default(),
            None => self.0.opts.default_tags.clone(),
        }
    }

    pub(crate) fn ticks(&self, at: Instant) -> f64 {
        at.saturating_duration_since(self.0.origin).as_secs_f64() * 1000.0
    }

    /// Decides whether a new trace is sampled.
    pub fn should_sample(&self, priority: u8) -> bool {
        let sampling = &self.0.opts.sampling;
        if sampling.min_priority.is_some_and(|min| priority < min) {
            return false;
        }
        if let Some(limiter) = &self.0.limiter {
            return limiter.lock().unwrap_or_else(|e| e.into_inner()).check();
        }
        if sampling.rate <= 0.0 {
            return false;
        }
        if sampling.rate >= 1.0 {
            return true;
        }
        let n = self.0.counter.fetch_add(1, Ordering::Relaxed) + 1;
        if n as f64 * sampling.rate >= 1.0 {
            self.0.counter.store(0, Ordering::Relaxed);
            return true;
        }
        false
    }

    /// Starts a span. The tracer decides on sampling unless `opts.sampled` is set.
    pub fn start_span(&self, name: impl Into<String>, opts: SpanOptions) -> Span {
        let sampled = opts
            .sampled
            .unwrap_or_else(|| self.should_sample(opts.priority.unwrap_or(5)));
        Span::start(self, name.into(), opts, sampled)
    }

    pub(crate) fn span_started(&self, span: &SpanData) {
        for exporter in &self.0.opts.exporters {
            exporter.span_started(span);
        }
    }

    pub(crate) fn span_finished(&self, span: &SpanData) {
        for exporter in &self.0.opts.exporters {
            exporter.span_finished(span);
        }
    }
}

/// Token bucket, as in Jaeger clients: `traces_per_second` tokens refill each second.
struct RateLimiter {
    rate: f64,
    max: f64,
    balance: f64,
    last: Instant,
}

impl RateLimiter {
    fn new(rate: f64) -> Self {
        Self {
            rate,
            max: rate.max(1.0),
            balance: 0.0,
            last: Instant::now(),
        }
    }

    fn check(&mut self) -> bool {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last).as_secs_f64();
        self.last = now;
        self.balance = (self.balance + elapsed * self.rate).min(self.max);
        if self.balance >= 1.0 {
            self.balance -= 1.0;
            return true;
        }
        false
    }
}
