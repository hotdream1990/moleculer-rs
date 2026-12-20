// Ported from moleculerjs/moleculer src/tracing/span.js

use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde::Serialize;
use serde_json::{Map, Value};

use super::{Tracer, exporter::error_object};
use crate::Error;

/// Service a span belongs to.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct SpanService {
    /// Service name without the version.
    pub name: String,
    /// Service version; a number in the payload, as `version: 2` is in Moleculer.
    #[serde(
        skip_serializing_if = "Option::is_none",
        serialize_with = "version_number"
    )]
    pub version: Option<String>,
    /// Name with the version prefix.
    #[serde(rename = "fullName")]
    pub full_name: String,
}

fn version_number<S: serde::Serializer>(
    version: &Option<String>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    match version.as_deref().map(|v| (v, v.parse::<u64>())) {
        Some((_, Ok(n))) => serializer.serialize_u64(n),
        Some((v, Err(_))) => serializer.serialize_str(v),
        None => serializer.serialize_none(),
    }
}

impl SpanService {
    pub(crate) fn from_full_name(full_name: &str) -> Self {
        let split = full_name
            .strip_prefix('v')
            .and_then(|rest| rest.split_once('.'))
            .filter(|(v, _)| !v.is_empty() && v.bytes().all(|b| b.is_ascii_digit()));
        Self {
            name: split.map_or(full_name, |(_, n)| n).to_owned(),
            version: split.map(|(v, _)| v.to_owned()),
            full_name: full_name.to_owned(),
        }
    }
}

/// A log entry of a span.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct SpanLog {
    /// Entry name.
    pub name: String,
    /// Entry fields.
    pub fields: Map<String, Value>,
    /// Time in ms since the Unix epoch.
    pub time: f64,
    /// Ms since the span started.
    pub elapsed: f64,
}

/// Snapshot of a span, serialized like a Moleculer span. Times are ms since the Unix epoch.
#[derive(Debug, Clone, PartialEq, Serialize)]
#[non_exhaustive]
pub struct SpanData {
    /// Span name.
    pub name: String,
    /// `action`, `event` or `custom`.
    #[serde(rename = "type")]
    pub kind: String,
    /// Span ID.
    pub id: Arc<str>,
    /// ID of the trace; the request ID of the call chain.
    #[serde(rename = "traceID")]
    pub trace_id: Arc<str>,
    /// ID of the parent span; `null` for the first span of a trace, as Moleculer sends it.
    #[serde(rename = "parentID")]
    pub parent_id: Option<Arc<str>>,
    /// Owning service.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub service: Option<SpanService>,
    /// Priority for sampling. Default: 5.
    pub priority: u8,
    /// Whether the trace is sampled.
    pub sampled: bool,
    /// Start time.
    #[serde(rename = "startTime")]
    pub start_time: f64,
    /// Monotonic start, ms since the tracer was created.
    #[serde(rename = "startTicks")]
    pub start_ticks: f64,
    /// Finish time, once finished.
    #[serde(rename = "finishTime")]
    pub finish_time: Option<f64>,
    /// Duration in ms, once finished.
    pub duration: Option<f64>,
    /// Error, as `name`, `message`, `code`, `type` and `data`.
    pub error: Option<Value>,
    /// Log entries.
    pub logs: Vec<SpanLog>,
    /// Tags.
    pub tags: Map<String, Value>,
}

/// Options of [`Tracer::start_span`].
///
/// `#[non_exhaustive]`: build it with [`SpanOptions::new`] and the setters, or assign a public
/// field on a value. A struct literal, or `..Default::default()`, does not compile outside this
/// crate.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct SpanOptions {
    /// Span ID. Generated when `None`.
    pub id: Option<Arc<str>>,
    /// `action`, `event` or `custom` (default).
    pub kind: Option<String>,
    /// Trace ID. Defaults to the span ID.
    pub trace_id: Option<Arc<str>>,
    /// Parent span ID.
    pub parent_id: Option<Arc<str>>,
    /// Owning service.
    pub service: Option<SpanService>,
    /// Decision of the trace; the tracer decides when `None`.
    pub sampled: Option<bool>,
    /// Priority for sampling. Default: 5.
    pub priority: Option<u8>,
    /// Initial tags.
    pub tags: Map<String, Value>,
}

impl SpanOptions {
    /// Options of a custom span: sampled by the tracer, no parent.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the span ID. Default: generated.
    pub fn id(mut self, id: impl Into<Arc<str>>) -> Self {
        self.id = Some(id.into());
        self
    }

    /// Sets the kind: `action`, `event` or `custom`. Default: `custom`.
    pub fn kind(mut self, kind: impl Into<String>) -> Self {
        self.kind = Some(kind.into());
        self
    }

    /// Sets the owning service. Default: none.
    pub fn service(mut self, service: SpanService) -> Self {
        self.service = Some(service);
        self
    }

    /// Sets the sampling decision of the trace. Default: none, the tracer decides.
    pub fn sampled(mut self, sampled: bool) -> Self {
        self.sampled = Some(sampled);
        self
    }

    /// Sets the priority used for sampling. Default: 5.
    pub fn priority(mut self, priority: u8) -> Self {
        self.priority = Some(priority);
        self
    }

    /// Adds a tag.
    pub fn tag(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.tags.insert(key.into(), value.into());
        self
    }

    /// Sets the trace ID.
    pub fn trace_id(mut self, trace_id: impl Into<Arc<str>>) -> Self {
        self.trace_id = Some(trace_id.into());
        self
    }

    /// Sets the ID of the parent span.
    pub fn parent_id(mut self, parent_id: impl Into<Arc<str>>) -> Self {
        self.parent_id = Some(parent_id.into());
        self
    }

    /// Joins the trace of `parent`: its trace ID, its ID as the parent and its sampling decision
    /// (`parentSpan` in Moleculer). Does nothing for a span of a broker without tracing.
    pub fn parent(mut self, parent: &Span) -> Self {
        if let Some(data) = parent.data() {
            self.trace_id = Some(data.trace_id);
            self.parent_id = Some(data.id);
            self.sampled = Some(data.sampled);
        }
        self
    }
}

/// A span in progress. Cheap to clone. [`finish`](Self::finish) it to export it.
/// Without a tracer (tracing off) every method does nothing.
#[derive(Clone)]
pub struct Span(Option<Arc<Inner>>);

struct Inner {
    tracer: Tracer,
    start: Instant,
    data: Mutex<SpanData>,
}

impl Span {
    pub(crate) fn disabled() -> Self {
        Self(None)
    }

    pub(crate) fn start(tracer: &Tracer, name: String, opts: SpanOptions, sampled: bool) -> Self {
        let id = opts.id.unwrap_or_else(|| tracer.uid());
        let start = Instant::now();
        let mut tags = tracer.default_tags();
        tags.extend(opts.tags);
        let data = SpanData {
            name,
            kind: opts.kind.unwrap_or_else(|| "custom".into()),
            trace_id: opts.trace_id.unwrap_or_else(|| id.clone()),
            id,
            parent_id: opts.parent_id,
            service: opts.service,
            priority: opts.priority.unwrap_or(5),
            sampled,
            start_time: epoch_ms(),
            start_ticks: tracer.ticks(start),
            finish_time: None,
            duration: None,
            error: None,
            logs: Vec::new(),
            tags,
        };
        if sampled {
            tracer.span_started(&data);
        }
        Self(Some(Arc::new(Inner {
            tracer: tracer.clone(),
            start,
            data: Mutex::new(data),
        })))
    }

    fn with<R>(&self, f: impl FnOnce(&Inner, &mut SpanData) -> R) -> Option<R> {
        let inner = self.0.as_ref()?;
        let mut data: MutexGuard<SpanData> = inner.data.lock().unwrap_or_else(|e| e.into_inner());
        Some(f(inner, &mut data))
    }

    /// Span ID. Empty when tracing is off.
    pub fn id(&self) -> Arc<str> {
        self.with(|_, d| d.id.clone()).unwrap_or_else(|| "".into())
    }

    /// Trace ID. Empty when tracing is off.
    pub fn trace_id(&self) -> Arc<str> {
        self.with(|_, d| d.trace_id.clone())
            .unwrap_or_else(|| "".into())
    }

    /// Whether the trace is sampled.
    pub fn sampled(&self) -> bool {
        self.with(|_, d| d.sampled).unwrap_or(false)
    }

    /// Whether the span has not finished yet.
    pub fn is_active(&self) -> bool {
        self.with(|_, d| d.finish_time.is_none()).unwrap_or(false)
    }

    /// Copy of the current state.
    pub fn data(&self) -> Option<SpanData> {
        self.with(|_, d| d.clone())
    }

    /// Adds a tag, replacing an earlier one with the same key.
    pub fn add_tag(&self, key: impl Into<String>, value: impl Into<Value>) -> &Self {
        self.with(|_, d| d.tags.insert(key.into(), value.into()));
        self
    }

    /// Adds tags, replacing earlier ones with the same keys.
    pub fn add_tags(&self, tags: Map<String, Value>) -> &Self {
        self.with(|_, d| d.tags.extend(tags));
        self
    }

    /// Adds a log entry.
    pub fn log(&self, name: impl Into<String>, fields: Map<String, Value>) -> &Self {
        self.with(|i, d| {
            let elapsed = i.start.elapsed().as_secs_f64() * 1000.0;
            let time = d.start_time + elapsed;
            let name = name.into();
            d.logs.push(SpanLog {
                name,
                fields,
                time,
                elapsed,
            });
        });
        self
    }

    /// Marks the span as failed.
    pub fn set_error(&self, err: &Error) -> &Self {
        self.with(|i, d| d.error = Some(error_object(err, &i.tracer.opts().error_fields)));
        self
    }

    /// Finishes the span and exports it. Does nothing when it already finished.
    pub fn finish(&self) {
        // The exporters get the span while it is locked: they cannot reach it, and need no copy.
        self.with(|i, d| {
            if d.finish_time.is_some() {
                return;
            }
            let elapsed = i.start.elapsed().as_secs_f64() * 1000.0;
            d.finish_time = Some(d.start_time + elapsed);
            d.duration = Some(elapsed);
            if d.sampled {
                i.tracer.span_finished(d);
            }
        });
    }

    /// Starts a child span in the same trace.
    pub fn start_span(&self, name: impl Into<String>) -> Span {
        let Some((tracer, opts, sampled)) = self.with(|i, d| {
            let opts = SpanOptions {
                trace_id: Some(d.trace_id.clone()),
                parent_id: Some(d.id.clone()),
                service: d.service.clone(),
                ..SpanOptions::default()
            };
            (i.tracer.clone(), opts, d.sampled)
        }) else {
            return Span::disabled();
        };
        Span::start(&tracer, name.into(), opts, sampled)
    }
}

fn epoch_ms() -> f64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    now.as_millis() as f64
}
