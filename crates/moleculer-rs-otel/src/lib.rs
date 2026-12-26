// Bridge for moleculerjs/moleculer src/tracing/exporters/*.js, into the OpenTelemetry API

//! Exports Moleculer spans as OpenTelemetry spans.
//!
//! Depends on the OpenTelemetry API only. Install your own SDK and exporter, then register
//! [`OtelExporter`] with [`Tracing::exporter`](moleculer_rs_core::Tracing::exporter).
//!
//! Every node puts a request in the same trace: the trace ID comes from the Moleculer trace ID.
//! Parent links inside this process are exact. Links between nodes are not, because the API
//! cannot set span IDs: a span continued from another node points to an ID derived from the
//! Moleculer parent ID, the way Moleculer's Zipkin exporter does. To get the trace ID, the first
//! span of a trace points to such an ID too, one that no span has, so backends show its parent
//! as missing, and the SDK's sampler sees a sampled remote parent instead of a new trace (a
//! `ParentBased` sampler keeps it, so sample with Moleculer's own setting). Every span carries
//! the attributes `moleculer.span_id`, `moleculer.trace_id` and `moleculer.parent_id`.

use std::{
    collections::HashMap,
    sync::{Mutex, MutexGuard},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use moleculer_rs_core::{Exporter, Map, SpanData, Value};
use opentelemetry::{
    Context, Key, KeyValue,
    trace::{
        Span as _, SpanContext, SpanId, SpanKind, Status, TraceContextExt, TraceFlags, TraceId,
        TraceState, Tracer,
    },
};

/// Turns finished Moleculer spans into OpenTelemetry spans.
pub struct OtelExporter<T: Tracer> {
    tracer: T,
    live: Mutex<HashMap<String, Live<T::Span>>>,
}

impl<T: Tracer> std::fmt::Debug for OtelExporter<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("OtelExporter").finish_non_exhaustive()
    }
}

struct Live<S> {
    span: S,
    context: SpanContext,
}

impl OtelExporter<opentelemetry::global::BoxedTracer> {
    /// Uses the global tracer provider.
    pub fn global() -> Self {
        Self::new(opentelemetry::global::tracer("moleculer-rs"))
    }
}

impl<T> OtelExporter<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    /// Uses the given tracer, e.g. one of your SDK.
    pub fn new(tracer: T) -> Self {
        Self {
            tracer,
            live: Mutex::default(),
        }
    }

    fn live(&self) -> MutexGuard<'_, HashMap<String, Live<T::Span>>> {
        self.live.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn start(&self, data: &SpanData) -> Live<T::Span> {
        let known = data
            .parent_id
            .as_deref()
            .and_then(|id| self.live().get(id).map(|p| p.context.clone()));
        let parent = Context::new().with_remote_span_context(known.unwrap_or_else(|| {
            // A first span has no parent, but a parent is the only way to choose its trace ID.
            let id = data.parent_id.as_deref().unwrap_or(&data.trace_id);
            let (trace, span) = (trace_id(&data.trace_id), span_id(id));
            SpanContext::new(trace, span, TraceFlags::SAMPLED, true, TraceState::NONE)
        }));
        let remote = data.tags.get("remoteCall").is_some_and(|v| v == true);
        let kind = match (data.kind.as_str(), remote) {
            ("action", true) => SpanKind::Server,
            ("event", true) => SpanKind::Consumer,
            _ => SpanKind::Internal,
        };
        let builder = self
            .tracer
            .span_builder(data.name.clone())
            .with_kind(kind)
            .with_start_time(system_time(data.start_time));
        let span = self.tracer.build_with_context(builder, &parent);
        let context = span.span_context().clone();
        Live { span, context }
    }
}

impl<T> Exporter for OtelExporter<T>
where
    T: Tracer + Send + Sync + 'static,
    T::Span: Send + Sync + 'static,
{
    fn span_started(&self, span: &SpanData) {
        let live = self.start(span);
        self.live().insert(span.id.to_string(), live);
    }

    fn span_finished(&self, data: &SpanData) {
        let found = self.live().remove(&*data.id);
        let mut span = found.unwrap_or_else(|| self.start(data)).span;
        span.set_attribute(KeyValue::new("moleculer.span_id", data.id.to_string()));
        span.set_attribute(KeyValue::new(
            "moleculer.trace_id",
            data.trace_id.to_string(),
        ));
        if let Some(parent) = &data.parent_id {
            span.set_attribute(KeyValue::new("moleculer.parent_id", parent.to_string()));
        }
        let mut tags = data.tags.clone();
        if let Some(error) = &data.error {
            tags.insert("error".into(), error.clone());
            let message = error.get("message").and_then(Value::as_str).unwrap_or("");
            span.set_status(Status::error(message.to_owned()));
        }
        for attr in attributes(&tags) {
            span.set_attribute(attr);
        }
        for log in &data.logs {
            span.add_event_with_timestamp(
                log.name.clone(),
                system_time(log.time),
                attributes(&log.fields),
            );
        }
        span.end_with_timestamp(system_time(data.finish_time.unwrap_or(data.start_time)));
    }

    fn stop(&self) {
        self.live().clear();
    }
}

/// Flattens nested tags to one level: `{"a": {"b": 1}}` becomes `{"a.b": 1}`.
fn flatten_tags(tags: &Map<String, Value>) -> Map<String, Value> {
    fn flatten_into(out: &mut Map<String, Value>, path: &str, tags: &Map<String, Value>) {
        for (key, value) in tags {
            let name = if path.is_empty() {
                key.clone()
            } else {
                format!("{path}.{key}")
            };
            match value {
                Value::Object(map) => flatten_into(out, &name, map),
                other => {
                    out.insert(name, other.clone());
                }
            }
        }
    }
    let mut out = Map::new();
    flatten_into(&mut out, "", tags);
    out
}

fn attributes(tags: &Map<String, Value>) -> Vec<KeyValue> {
    flatten_tags(tags)
        .into_iter()
        .filter_map(|(key, value)| {
            let value: opentelemetry::Value = match value {
                Value::Null => return None,
                Value::Bool(b) => b.into(),
                Value::Number(n) => match n.as_i64() {
                    Some(i) => i.into(),
                    None => n.as_f64()?.into(),
                },
                Value::String(s) => s.into(),
                other => other.to_string().into(),
            };
            Some(KeyValue::new(Key::from(key), value))
        })
        .collect()
}

fn system_time(ms: f64) -> SystemTime {
    UNIX_EPOCH + Duration::from_secs_f64((ms / 1000.0).max(0.0))
}

fn trace_id(id: &str) -> TraceId {
    TraceId::from(hex(id, 32).max(1))
}

fn span_id(id: &str) -> SpanId {
    SpanId::from((hex(id, 16) as u64).max(1))
}

/// The first `digits` hex digits of a UUID-like ID; other IDs are hashed.
fn hex(id: &str, digits: usize) -> u128 {
    let plain: String = id.chars().filter(|c| *c != '-').collect();
    match plain.get(..digits).map(|s| u128::from_str_radix(s, 16)) {
        Some(Ok(n)) => n,
        _ => (u128::from(fnv(&plain, 0xcbf2_9ce4_8422_2325)) << 64) | u128::from(fnv(&plain, 7)),
    }
}

fn fnv(s: &str, seed: u64) -> u64 {
    s.bytes().fold(seed, |h, b| {
        (h ^ u64::from(b)).wrapping_mul(0x0100_0000_01b3)
    })
}
