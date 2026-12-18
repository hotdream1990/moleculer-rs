// Zipkin v2 span body, shared by the Zipkin and NewRelic exporters.

use std::hash::{DefaultHasher, Hash, Hasher};

use moleculer_rs_core::SpanData;
use serde_json::{Map, Value, json};

use crate::common::{merge_tags, scaled};

/// Zipkin-format options.
#[derive(Debug, Clone, Copy, Default)]
pub struct PayloadOptions {
    /// Sets `debug` in the v2 payload. Default: `false`.
    pub debug: bool,
    /// Sets `shared` in the v2 payload. Default: `false`.
    pub shared: bool,
}

/// First 16 chars of the ID without dashes; `null` when empty. An ID that is not hex of at most
/// 32 chars (they come from other nodes) becomes 16 hex digits of its hash: the same input gives
/// the same ID, so the spans of a trace still match.
pub(crate) fn convert_id(id: &str) -> Value {
    if id.is_empty() {
        return Value::Null;
    }
    let plain = id.replace('-', "");
    if (1..=32).contains(&plain.len()) && plain.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Value::String(plain[..plain.len().min(16)].to_ascii_lowercase());
    }
    let mut hasher = DefaultHasher::new();
    id.hash(&mut hasher);
    Value::String(format!("{:016x}", hasher.finish()))
}

fn micros(ts: Option<f64>) -> Value {
    ts.map_or(Value::Null, |t| scaled(t, 1000.0))
}

/// `kind` is `SERVER` (Zipkin) or `CONSUMER` (NewRelic); NewRelic adds the `sr` and `ss` annotations.
pub(crate) fn make_payload(
    span: &SpanData,
    kind: &str,
    sr_ss: bool,
    opts: PayloadOptions,
    defaults: &Map<String, Value>,
) -> Value {
    let service = span
        .service
        .as_ref()
        .map_or(Value::Null, |s| Value::String(s.full_name.clone()));
    let mut annotations = Vec::new();
    if sr_ss {
        annotations.push(json!({ "timestamp": micros(Some(span.start_time)), "value": "sr" }));
        annotations.push(json!({ "timestamp": micros(span.finish_time), "value": "ss" }));
    }
    let mut tags = Map::new();
    tags.insert("service".into(), service.clone());
    tags.insert("span.type".into(), span.kind.clone().into());
    if let Some(err) = &span.error {
        match err {
            Value::Object(o) => {
                if let Some(msg) = o.get("message") {
                    tags.insert("error".into(), msg.clone());
                }
            }
            _ => {
                tags.insert("error".into(), "Unknown error".into());
            }
        }
        annotations.push(json!({
            "value": "error",
            "endpoint": { "serviceName": service, "ipv4": "", "port": 0 },
            "timestamp": micros(span.finish_time),
        }));
    }
    merge_tags(&mut tags, defaults, span);
    json!({
        "name": span.name,
        "kind": kind,
        "traceId": convert_id(&span.trace_id),
        "id": convert_id(&span.id),
        "parentId": span.parent_id.as_deref().map_or(Value::Null, convert_id),
        "localEndpoint": { "serviceName": service },
        "remoteEndpoint": { "serviceName": service },
        "annotations": annotations,
        "timestamp": micros(Some(span.start_time)),
        "duration": micros(span.duration),
        "tags": tags,
        "debug": opts.debug,
        "shared": opts.shared,
    })
}
