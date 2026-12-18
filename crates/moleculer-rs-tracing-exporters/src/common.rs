// Shared by the exporters: span buffer with a background sender, JS-style tag flattening.

use std::{
    collections::VecDeque,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

use moleculer_rs_core::{BoxFuture, SpanData};
use serde_json::{Map, Value};
use tokio::{task::JoinHandle, time::MissedTickBehavior};

/// Uploads one batch of spans.
pub(crate) type Sender = Arc<dyn Fn(Vec<SpanData>) -> BoxFuture<()> + Send + Sync>;

/// Most spans waiting for an upload; the oldest are dropped past it.
const MAX_QUEUE: usize = 10_000;
/// Most spans in one upload.
const MAX_BATCH: usize = 1_000;
/// Text a tag value (or the error) may hold; the rest is cut. Params and meta come from callers.
const MAX_TAG_BYTES: usize = 4 * 1024;

/// Buffers finished spans and hands them to the sender every interval, one batch at a time.
pub(crate) struct Batcher {
    interval: Duration,
    queue: Mutex<VecDeque<SpanData>>,
    /// Set when spans were dropped, until the next upload round.
    dropped: AtomicBool,
    timer: Mutex<Option<JoinHandle<()>>>,
    /// Between `start` and `stop`: otherwise nothing would ever send what is queued.
    running: AtomicBool,
}

impl Batcher {
    pub fn new(interval: Duration) -> Self {
        Self {
            interval,
            queue: Mutex::default(),
            dropped: AtomicBool::new(false),
            timer: Mutex::default(),
            running: AtomicBool::new(false),
        }
    }

    pub fn push(&self, span: &SpanData) {
        if !self.running.load(Ordering::Acquire) {
            return;
        }
        let mut span = span.clone();
        shrink(&mut span);
        let mut queue = lock(&self.queue);
        if queue.len() >= MAX_QUEUE {
            queue.pop_front();
            if !self.dropped.swap(true, Ordering::Relaxed) {
                tracing::warn!("tracing span queue is full, the oldest spans are dropped");
            }
        }
        queue.push_back(span);
    }

    fn take_batch(&self) -> Vec<SpanData> {
        let mut queue = lock(&self.queue);
        let n = queue.len().min(MAX_BATCH);
        queue.drain(..n).collect()
    }

    pub fn start(self: &Arc<Self>, send: Sender) {
        let mut timer = lock(&self.timer);
        if self.interval.is_zero() || timer.is_some() {
            return;
        }
        let this = self.clone();
        self.running.store(true, Ordering::Release);
        *timer = Some(tokio::spawn(async move {
            let mut ticker = tokio::time::interval(this.interval);
            ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
            ticker.tick().await;
            loop {
                ticker.tick().await;
                this.dropped.store(false, Ordering::Relaxed);
                loop {
                    let spans = this.take_batch();
                    if spans.is_empty() {
                        break;
                    }
                    // One upload at a time: a slow backend must not pile up tasks and batches.
                    send(spans).await;
                }
            }
        }));
    }

    pub fn stop(&self) {
        self.running.store(false, Ordering::Release);
        lock(&self.queue).clear();
        if let Some(timer) = lock(&self.timer).take() {
            timer.abort();
        }
    }
}

/// Cuts what a queued span holds to a bounded size: tag values and the error to
/// `MAX_TAG_BYTES` of text each. Logs are not sent by any exporter, so they are dropped.
fn shrink(span: &mut SpanData) {
    span.logs.clear();
    for value in span.tags.values_mut().chain(span.error.as_mut()) {
        let mut budget = MAX_TAG_BYTES;
        cut(value, &mut budget);
    }
}

/// Keeps the first `budget` bytes of text of `v`: strings are cut, and so are the arrays and
/// objects past the point where the budget runs out. Other values cost 8 bytes each.
fn cut(v: &mut Value, budget: &mut usize) {
    match v {
        Value::String(s) => {
            let mut end = s.len().min(*budget);
            while !s.is_char_boundary(end) {
                end -= 1;
            }
            s.truncate(end);
            *budget -= end;
        }
        Value::Array(list) => {
            let mut keep = 0;
            for item in list.iter_mut() {
                if *budget == 0 {
                    break;
                }
                cut(item, budget);
                keep += 1;
            }
            list.truncate(keep);
        }
        Value::Object(map) => map.retain(|key, item| {
            if key.len() > *budget {
                *budget = 0;
                return false;
            }
            *budget -= key.len();
            cut(item, budget);
            true
        }),
        _ => *budget = budget.saturating_sub(8),
    }
}

fn lock<T>(m: &Mutex<T>) -> MutexGuard<'_, T> {
    m.lock().unwrap_or_else(|e| e.into_inner())
}

/// `String(value)` of JS.
fn js_string(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "null".into(),
        Value::Number(n) => match n.as_f64() {
            Some(f) if n.is_f64() && f.fract() == 0.0 && f.abs() < 1e21 => format!("{f}"),
            _ => n.to_string(),
        },
        Value::Array(a) => a
            .iter()
            .map(|e| {
                if e.is_null() {
                    String::new()
                } else {
                    js_string(e)
                }
            })
            .collect::<Vec<_>>()
            .join(","),
        Value::Object(_) => "[object Object]".into(),
        Value::Bool(b) => b.to_string(),
    }
}

/// Moleculer's `flattenTags(obj, true, path)`: objects and arrays become `a.b` keys, leaves
/// become strings.
pub(crate) fn flatten_strings(out: &mut Map<String, Value>, path: &str, v: &Value) {
    let mut put = |key: String, val: &Value| match val {
        Value::Object(_) | Value::Array(_) => flatten_strings(out, &key, val),
        leaf => {
            out.insert(key, Value::String(js_string(leaf)));
        }
    };
    let name = |k: &str| {
        if path.is_empty() {
            k.to_owned()
        } else {
            format!("{path}.{k}")
        }
    };
    match v {
        Value::Object(map) => map.iter().for_each(|(k, e)| put(name(k), e)),
        Value::Array(list) => list
            .iter()
            .enumerate()
            .for_each(|(i, e)| put(name(&i.to_string()), e)),
        _ => {}
    }
}

/// Span tags then the error fields, as in `Object.assign(tags, defaults, flatten(span.tags), flatten(error, "error"))`.
pub(crate) fn merge_tags(
    base: &mut Map<String, Value>,
    defaults: &Map<String, Value>,
    span: &SpanData,
) {
    base.extend(defaults.clone());
    flatten_strings(base, "", &Value::Object(span.tags.clone()));
    if let Some(err) = span.error.as_ref().filter(|e| e.is_object()) {
        flatten_strings(base, "error", err);
    }
}

/// Default tags flattened to strings once.
pub(crate) fn flatten_defaults(tags: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    flatten_strings(&mut out, "", &Value::Object(tags.clone()));
    out
}

/// A time in ms as a rounded integer scaled by `factor` (JS `Math.round(ts * factor)`).
pub(crate) fn scaled(ts: f64, factor: f64) -> Value {
    Value::from((ts * factor + 0.5).floor() as i64)
}
