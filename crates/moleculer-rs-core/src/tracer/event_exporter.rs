// Ported from moleculerjs/moleculer src/tracing/exporters/event.js

use std::{
    sync::{Arc, Mutex, MutexGuard},
    time::Duration,
};

use serde_json::Value;
use tokio::task::JoinHandle;

use super::{Exporter, SpanData};
use crate::{EventOptions, ServiceBroker};

/// Converts a span to the event payload.
pub type SpanConverter = Arc<dyn Fn(&SpanData) -> Value + Send + Sync>;

/// Settings of [`EventExporter`].
///
/// `#[non_exhaustive]`: build it with `EventExporterOptions::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Clone)]
#[non_exhaustive]
pub struct EventExporterOptions {
    /// Event to send. Default: `$tracing.spans`.
    pub event_name: String,
    /// Sends spans when they start. Default: `false`.
    pub send_start_span: bool,
    /// Sends spans when they finish. Default: `true`.
    pub send_finish_span: bool,
    /// Broadcasts instead of emitting. Default: `false`.
    pub broadcast: bool,
    /// Target groups; empty means all.
    pub groups: Vec<String>,
    /// How often to send the queued spans. Zero sends each span at once. Default: 5 s.
    pub interval: Duration,
    /// Custom payload of a span. By default the span as Moleculer serializes it.
    pub span_converter: Option<SpanConverter>,
}

impl Default for EventExporterOptions {
    fn default() -> Self {
        Self {
            event_name: "$tracing.spans".into(),
            send_start_span: false,
            send_finish_span: true,
            broadcast: false,
            groups: Vec::new(),
            interval: Duration::from_secs(5),
            span_converter: None,
        }
    }
}

impl EventExporterOptions {
    /// Sets the event to send. Default: `$tracing.spans`.
    pub fn event_name(mut self, event_name: impl Into<String>) -> Self {
        self.event_name = event_name.into();
        self
    }

    /// Sends spans when they start. Default: `false`.
    pub fn send_start_span(mut self, send_start_span: bool) -> Self {
        self.send_start_span = send_start_span;
        self
    }

    /// Sends spans when they finish. Default: `true`.
    pub fn send_finish_span(mut self, send_finish_span: bool) -> Self {
        self.send_finish_span = send_finish_span;
        self
    }

    /// Broadcasts the event instead of emitting it. Default: `false`.
    pub fn broadcast(mut self, broadcast: bool) -> Self {
        self.broadcast = broadcast;
        self
    }

    /// Sets the target groups. Default: none, all groups.
    pub fn groups<I, S>(mut self, groups: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.groups = groups.into_iter().map(Into::into).collect();
        self
    }

    /// Sets how often to send the queued spans; zero sends each span at once. Default: 5 s.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = interval;
        self
    }

    /// Sets a custom payload of a span. Default: the span as Moleculer serializes it.
    pub fn span_converter(
        mut self,
        converter: impl Fn(&SpanData) -> Value + Send + Sync + 'static,
    ) -> Self {
        self.span_converter = Some(Arc::new(converter));
        self
    }
}

/// Sends spans in batches as an event, in the shape of Moleculer's event exporter.
pub struct EventExporter(Arc<Shared>);

struct Shared {
    opts: EventExporterOptions,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    queue: Vec<SpanData>,
    broker: Option<ServiceBroker>,
    timer: Option<JoinHandle<()>>,
}

impl Default for EventExporter {
    fn default() -> Self {
        Self::new(EventExporterOptions::default())
    }
}

impl EventExporter {
    /// Creates the exporter.
    pub fn new(opts: EventExporterOptions) -> Self {
        Self(Arc::new(Shared {
            opts,
            state: Mutex::default(),
        }))
    }
}

impl Shared {
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn push(&self, span: &SpanData) {
        if span.tags.get("eventName").and_then(Value::as_str) == Some(&self.opts.event_name) {
            return;
        }
        let mut state = self.state();
        // Before `init` and after `stop` nothing would ever send the span.
        if state.broker.is_none() {
            return;
        }
        state.queue.push(span.clone());
        drop(state);
        if self.opts.interval.is_zero() {
            self.flush();
        }
    }

    fn flush(&self) {
        let (spans, broker) = {
            let mut state = self.state();
            let Some(broker) = state.broker.clone().filter(|_| !state.queue.is_empty()) else {
                return;
            };
            (std::mem::take(&mut state.queue), broker)
        };
        let data = spans
            .iter()
            .map(|span| match &self.opts.span_converter {
                Some(convert) => convert(span),
                None => serde_json::to_value(span).unwrap_or(Value::Null),
            })
            .collect::<Vec<_>>();
        let Ok(rt) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let (name, broadcast) = (self.opts.event_name.clone(), self.opts.broadcast);
        let opts = EventOptions {
            groups: self.opts.groups.clone(),
            ..EventOptions::default()
        };
        rt.spawn(async move {
            let data = Value::Array(data);
            let res = if broadcast {
                broker.broadcast_with(&name, data, opts).await
            } else {
                broker.emit_with(&name, data, opts).await
            };
            if let Err(err) = res {
                tracing::warn!(%err, "tracing spans not sent");
            }
        });
    }
}

impl Exporter for EventExporter {
    fn init(&self, broker: &ServiceBroker) {
        let shared = self.0.clone();
        let mut state = self.0.state();
        state.broker = Some(broker.clone());
        let interval = shared.opts.interval;
        if !interval.is_zero() && state.timer.is_none() {
            state.timer = Some(tokio::spawn(async move {
                let mut ticker = tokio::time::interval(interval);
                ticker.tick().await;
                loop {
                    ticker.tick().await;
                    shared.flush();
                }
            }));
        }
    }

    fn span_started(&self, span: &SpanData) {
        if self.0.opts.send_start_span {
            self.0.push(span);
        }
    }

    fn span_finished(&self, span: &SpanData) {
        if self.0.opts.send_finish_span {
            self.0.push(span);
        }
    }

    fn stop(&self) {
        let mut state = self.0.state();
        if let Some(timer) = state.timer.take() {
            timer.abort();
        }
        state.broker = None;
    }
}
