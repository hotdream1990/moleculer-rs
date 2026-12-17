// Ported from moleculerjs/moleculer src/tracing/tracer.js (options)

use std::sync::Arc;

use serde_json::{Map, Value};

use super::Exporter;

/// Sampling of traces. A trace is sampled once; every span in it follows that decision.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Sampling {
    /// Share of traces to keep: `0.0` never, `1.0` always, otherwise every `1/rate`-th trace.
    pub rate: f64,
    /// Keeps at most this many traces per second (`0.1` is one per 10 s). Overrides `rate`.
    pub traces_per_second: Option<f64>,
    /// Drops spans with a lower priority.
    pub min_priority: Option<u8>,
}

impl Default for Sampling {
    fn default() -> Self {
        Self {
            rate: 1.0,
            traces_per_second: None,
            min_priority: None,
        }
    }
}

/// Which part of a value goes into the span tags.
#[derive(Debug, Clone, Default, PartialEq)]
pub enum Fields {
    /// Nothing.
    #[default]
    None,
    /// The whole value.
    All,
    /// Only these keys of an object.
    Only(Vec<String>),
}

impl Fields {
    pub(crate) fn pick(&self, value: &Value) -> Option<Value> {
        match (self, value) {
            (Self::None, _) => None,
            (Self::All, v) => Some(v.clone()),
            (Self::Only(keys), Value::Object(map)) => Some(Value::Object(
                keys.iter()
                    .filter_map(|k| Some((k.clone(), map.get(k)?.clone())))
                    .collect(),
            )),
            (Self::Only(_), _) => None,
        }
    }
}

/// What the span of an action or event handler records. Params are captured by default.
#[derive(Debug, Clone, PartialEq)]
pub struct TagFields {
    /// Action params or event payload.
    pub params: Fields,
    /// Context meta.
    pub meta: Fields,
    /// Action response. Ignored for events.
    pub response: Fields,
}

impl Default for TagFields {
    fn default() -> Self {
        Self {
            params: Fields::All,
            meta: Fields::None,
            response: Fields::None,
        }
    }
}

/// Tracing of one action or event handler, as its `tracing` option in Moleculer.
#[derive(Debug, Clone, PartialEq)]
pub enum HandlerTracing {
    /// No span for this handler, e.g. a health check.
    Off,
    /// A span recording these fields instead of the broker's, e.g. to keep a password out.
    Tags(TagFields),
}

/// Tracing settings. Pass them to [`BrokerBuilder::tracing`](crate::BrokerBuilder::tracing).
#[derive(Clone)]
pub struct Tracing {
    /// Trace sampling.
    pub sampling: Sampling,
    /// Traces local action handlers. Default: `true`.
    pub actions: bool,
    /// Traces local event handlers. Default: `false`.
    pub events: bool,
    /// Tags added to every span.
    pub default_tags: Map<String, Value>,
    /// Tags of action spans.
    pub action_tags: TagFields,
    /// Tags of event spans.
    pub event_tags: TagFields,
    /// Receivers of the sampled spans.
    pub exporters: Vec<Arc<dyn Exporter>>,
}

impl Default for Tracing {
    fn default() -> Self {
        Self {
            sampling: Sampling::default(),
            actions: true,
            events: false,
            default_tags: Map::new(),
            action_tags: TagFields::default(),
            event_tags: TagFields::default(),
            exporters: Vec::new(),
        }
    }
}

impl Tracing {
    /// Adds an exporter.
    pub fn exporter(mut self, exporter: impl Exporter) -> Self {
        self.exporters.push(Arc::new(exporter));
        self
    }

    /// Sets the sampling.
    pub fn sampling(mut self, sampling: Sampling) -> Self {
        self.sampling = sampling;
        self
    }

    /// Turns tracing of event handlers on or off.
    pub fn events(mut self, events: bool) -> Self {
        self.events = events;
        self
    }
}
