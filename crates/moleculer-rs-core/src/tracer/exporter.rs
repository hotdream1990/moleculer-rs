// Ported from moleculerjs/moleculer src/tracing/exporters/base.js

use serde_json::{Map, Value, json};

use super::SpanData;
use crate::{Error, ServiceBroker};

/// Receives the sampled spans. Callbacks run inline, so they must not block.
pub trait Exporter: Send + Sync + 'static {
    /// Called when the broker starts.
    fn init(&self, _broker: &ServiceBroker) {}

    /// A span started.
    fn span_started(&self, _span: &SpanData) {}

    /// A span finished.
    fn span_finished(&self, _span: &SpanData) {}

    /// Called when the broker stops.
    fn stop(&self) {}
}

/// Flattens nested tags to one level: `{"a": {"b": 1}}` becomes `{"a.b": 1}`.
pub fn flatten_tags(tags: &Map<String, Value>) -> Map<String, Value> {
    let mut out = Map::new();
    flatten_into(&mut out, "", tags);
    out
}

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

/// Error as a span records it: the `fields` that the error has, as lodash `pick` does.
pub(crate) fn error_object(err: &Error, fields: &[String]) -> Value {
    let mut obj = Map::new();
    for field in fields {
        let value = match field.as_str() {
            "name" => Some(json!(err.name)),
            "message" => Some(json!(err.message)),
            "code" => Some(json!(err.code)),
            "type" => Some(err.kind.as_str())
                .filter(|k| !k.is_empty())
                .map(Into::into),
            "data" => err.data.clone(),
            "retryable" => Some(json!(err.retryable)),
            "nodeID" => err.node_id.clone().map(Into::into),
            "stack" => err.stack.clone().map(Into::into),
            other => err.extra.get(other).cloned(),
        };
        if let Some(value) = value {
            obj.insert(field.clone(), value);
        }
    }
    Value::Object(obj)
}
