// Ported from moleculerjs/moleculer src/tracing/tracer.js (options)

use std::sync::Arc;

use serde_json::{Map, Value};

use super::{Exporter, Tracer};

/// Computes the default tags once, when the broker starts; gets the tracer.
pub type DefaultTagsFn = Arc<dyn Fn(&Tracer) -> Map<String, Value> + Send + Sync>;

/// Fields of an error that a span records, as Moleculer's `errorFields` default.
pub(crate) const ERROR_FIELDS: [&str; 5] = ["name", "message", "code", "type", "data"];

/// Sampling of traces. A trace is sampled once; every span in it follows that decision.
///
/// `#[non_exhaustive]`: build it with `Sampling::default()` and the setters, or assign a
/// public field on a value. A struct literal, or `..Default::default()`, does not compile
/// outside this crate.
#[derive(Debug, Clone, Copy, PartialEq)]
#[non_exhaustive]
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

impl Sampling {
    /// Sets the share of traces to keep: `0.0` never, `1.0` always, otherwise every
    /// `1/rate`-th trace. Default: `1.0`.
    pub fn rate(mut self, rate: f64) -> Self {
        self.rate = rate;
        self
    }

    /// Keeps at most this many traces per second (`0.1` is one per 10 s), overriding `rate`.
    /// Default: no limit.
    pub fn traces_per_second(mut self, traces_per_second: f64) -> Self {
        self.traces_per_second = Some(traces_per_second);
        self
    }

    /// Drops spans with a lower priority. Default: none dropped.
    pub fn min_priority(mut self, min_priority: u8) -> Self {
        self.min_priority = Some(min_priority);
        self
    }
}

/// Which part of a value goes into the span tags.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub enum Fields {
    /// Nothing.
    #[default]
    None,
    /// The whole value.
    All,
    /// Only these paths, picked as lodash `pick` does in Moleculer: `loggedIn.username` gives
    /// `{ "loggedIn": { "username": .. } }`, and a key that contains a dot is taken as it is.
    Only(Vec<String>),
}

impl Fields {
    /// Only these paths, e.g. `Fields::only(["id", "user.name"])`.
    pub fn only<I, S>(paths: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        Self::Only(paths.into_iter().map(Into::into).collect())
    }

    pub(crate) fn pick(&self, value: &Value) -> Option<Value> {
        match self {
            Self::None => None,
            Self::All => Some(value.clone()),
            Self::Only(paths) => Some(pick_paths(value, paths)),
        }
    }
}

/// `_.pick(value, paths)`: an object with the paths that exist in `value`.
fn pick_paths(value: &Value, paths: &[String]) -> Value {
    let mut out = Map::new();
    for path in paths {
        let flat = value.as_object().and_then(|m| m.get(path));
        if let Some(found) = flat {
            out.insert(path.clone(), found.clone());
            continue;
        }
        let parts: Vec<&str> = path.split('.').collect();
        let found = parts.iter().try_fold(value, |v, part| match v {
            Value::Object(m) => m.get(*part),
            Value::Array(a) => a.get(part.parse::<usize>().ok()?),
            _ => None,
        });
        if let Some(found) = found {
            set_path(&mut out, &parts, found.clone());
        }
    }
    Value::Object(out)
}

fn set_path(out: &mut Map<String, Value>, parts: &[&str], value: Value) {
    match parts {
        [] => {}
        [last] => {
            out.insert((*last).to_owned(), value);
        }
        [first, rest @ ..] => {
            let slot = out
                .entry((*first).to_owned())
                .or_insert_with(|| Value::Object(Map::new()));
            if !slot.is_object() {
                *slot = Value::Object(Map::new());
            }
            if let Value::Object(inner) = slot {
                set_path(inner, rest, value);
            }
        }
    }
}

/// What the span of an action or event handler records. A field left `None` is not set here:
/// a handler takes the broker's setting for it, and the broker's takes the default (params
/// all, meta and response none). So `meta` can be set on the broker and `response` per handler,
/// as in Moleculer.
///
/// `#[non_exhaustive]`: build it with `TagFields::default()` and the setters, or assign a public
/// field on a value. A struct literal, or `..Default::default()`, does not compile outside this
/// crate.
#[derive(Debug, Clone, Default, PartialEq)]
#[non_exhaustive]
pub struct TagFields {
    /// Action params or event payload.
    pub params: Option<Fields>,
    /// Context meta.
    pub meta: Option<Fields>,
    /// Action response. Ignored for events.
    pub response: Option<Fields>,
}

impl TagFields {
    /// Sets the params fields.
    pub fn params(mut self, fields: Fields) -> Self {
        self.params = Some(fields);
        self
    }

    /// Sets the meta fields.
    pub fn meta(mut self, fields: Fields) -> Self {
        self.meta = Some(fields);
        self
    }

    /// Sets the response fields.
    pub fn response(mut self, fields: Fields) -> Self {
        self.response = Some(fields);
        self
    }

    /// `{ params: true, ...broker, ...handler }` of Moleculer, field by field.
    pub(crate) fn resolve(&self, handler: Option<&TagFields>) -> Picks {
        let pick = |own: fn(&TagFields) -> &Option<Fields>, default: Fields| {
            handler
                .and_then(|h| own(h).clone())
                .or_else(|| own(self).clone())
                .unwrap_or(default)
        };
        Picks {
            params: pick(|t| &t.params, Fields::All),
            meta: pick(|t| &t.meta, Fields::None),
            response: pick(|t| &t.response, Fields::None),
        }
    }
}

/// The fields of a handler's span tags, after the broker's and the handler's settings merged.
#[derive(Clone)]
pub(crate) struct Picks {
    pub params: Fields,
    pub meta: Fields,
    pub response: Fields,
}

/// Tracing of one action or event handler, as its `tracing` option in Moleculer.
#[derive(Debug, Clone, PartialEq)]
#[non_exhaustive]
pub enum HandlerTracing {
    /// No span for this handler, e.g. a health check.
    Off,
    /// A span recording these fields instead of the broker's, e.g. to keep a password out.
    Tags(TagFields),
}

/// Tracing settings. Pass them to [`BrokerBuilder::tracing`](crate::BrokerBuilder::tracing).
///
/// `#[non_exhaustive]`: build it with `Tracing::default()` and the setters, or assign a public
/// field on a value. A struct literal, or `..Default::default()`, does not compile outside this
/// crate.
#[derive(Clone)]
#[non_exhaustive]
pub struct Tracing {
    /// Trace sampling.
    pub sampling: Sampling,
    /// Traces local action handlers. Default: `true`.
    pub actions: bool,
    /// Traces local event handlers. Default: `false`.
    pub events: bool,
    /// Tags added to every span.
    pub default_tags: Map<String, Value>,
    /// Computes the tags added to every span when the broker starts, instead of `default_tags`
    /// (`defaultTags` as a function in Moleculer).
    pub default_tags_fn: Option<DefaultTagsFn>,
    /// Tags of action spans.
    pub action_tags: TagFields,
    /// Tags of event spans.
    pub event_tags: TagFields,
    /// Error fields a span records: `name`, `message`, `code`, `type`, `data`, `retryable`,
    /// `nodeID`, `stack` or a key of the error's extra fields. Default: `name`, `message`,
    /// `code`, `type` and `data`.
    pub error_fields: Vec<String>,
    /// Adds `stack` to the error fields (`stackTrace`).
    pub stack_trace: bool,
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
            default_tags_fn: None,
            action_tags: TagFields::default(),
            event_tags: TagFields::default(),
            error_fields: ERROR_FIELDS.iter().map(ToString::to_string).collect(),
            stack_trace: false,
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

    /// Turns tracing of action handlers on or off.
    pub fn actions(mut self, actions: bool) -> Self {
        self.actions = actions;
        self
    }

    /// Tags added to every span.
    pub fn default_tags(mut self, tags: Map<String, Value>) -> Self {
        self.default_tags = tags;
        self
    }

    /// Computes the tags added to every span when the broker starts.
    pub fn default_tags_fn(
        mut self,
        tags: impl Fn(&Tracer) -> Map<String, Value> + Send + Sync + 'static,
    ) -> Self {
        self.default_tags_fn = Some(Arc::new(tags));
        self
    }

    /// Fields of action spans, for all actions; an action's own `tracing` overrides them.
    pub fn action_tags(mut self, tags: TagFields) -> Self {
        self.action_tags = tags;
        self
    }

    /// Fields of event spans, for all event handlers.
    pub fn event_tags(mut self, tags: TagFields) -> Self {
        self.event_tags = tags;
        self
    }

    /// Error fields a span records.
    pub fn error_fields<I, S>(mut self, fields: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.error_fields = fields.into_iter().map(Into::into).collect();
        self
    }

    /// Records the error's `stack` too.
    pub fn stack_trace(mut self, stack_trace: bool) -> Self {
        self.stack_trace = stack_trace;
        self
    }
}
