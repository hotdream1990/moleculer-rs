// Ported from moleculerjs/moleculer src/tracing/exporters/datadog-simple.js

use std::{collections::HashMap, sync::Arc, time::Duration};

use moleculer_rs_core::{Exporter, ServiceBroker, SpanData};
use moleculer_rs_metrics_reporters::http::post_json_with_headers;
use serde_json::{Map, Value, json};

use crate::common::{Batcher, flatten_defaults, flatten_strings, scaled};

/// Sends spans to a Datadog agent (`/v0.4/traces`), as Moleculer's `DatadogSimple` exporter.
pub struct DatadogSimpleExporter {
    batcher: Arc<Batcher>,
    agent_url: String,
    default_tags: Map<String, Value>,
}

impl std::fmt::Debug for DatadogSimpleExporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DatadogSimpleExporter")
            .finish_non_exhaustive()
    }
}

impl Default for DatadogSimpleExporter {
    /// The agent URL comes from `DD_AGENT_URL`, else `http://localhost:8126/v0.4/traces`.
    fn default() -> Self {
        Self {
            batcher: Arc::new(Batcher::new(Duration::from_secs(5))),
            agent_url: std::env::var("DD_AGENT_URL")
                .unwrap_or_else(|_| "http://localhost:8126/v0.4/traces".into()),
            default_tags: Map::new(),
        }
    }
}

impl DatadogSimpleExporter {
    /// The exporter with Moleculer's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// URL of the agent's traces endpoint.
    pub fn agent_url(mut self, url: impl Into<String>) -> Self {
        self.agent_url = url.into();
        self
    }

    /// Time between two uploads; zero never uploads. Default: 5 s.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.batcher = Arc::new(Batcher::new(interval));
        self
    }

    /// Tags added to every span (flattened to strings).
    pub fn default_tags(mut self, tags: Map<String, Value>) -> Self {
        self.default_tags = flatten_defaults(&tags);
        self
    }
}

/// `parseInt(id.substring(0, 8), 16)`: the leading hex digits, `null` (NaN) without any.
fn id_to_number(id: &str) -> Value {
    let head: String = id.chars().take(8).collect();
    let digits: String = head.chars().take_while(char::is_ascii_hexdigit).collect();
    u64::from_str_radix(&digits, 16).map_or(Value::Null, Value::from)
}

fn dd_span(span: &SpanData, defaults: &Map<String, Value>) -> Value {
    let mut meta = defaults.clone();
    flatten_strings(&mut meta, "", &Value::Object(span.tags.clone()));
    if let Some(err) = span.error.as_ref().filter(|e| e.is_object()) {
        flatten_strings(&mut meta, "error", err);
    }
    let mut out = json!({
        "trace_id": id_to_number(&span.trace_id),
        "span_id": id_to_number(&span.id),
        "parent_id": span.parent_id.as_deref().map_or(Value::Null, id_to_number),
        "name": span.name,
        "service": span.service.as_ref().map_or(Value::Null, |s| s.full_name.clone().into()),
        "type": "custom",
        "start": scaled(span.start_time, 1e6),
        "duration": scaled(span.duration.unwrap_or(0.0), 1e6),
        "error": u8::from(span.error.is_some()),
        "meta": meta,
    });
    let action = span
        .tags
        .get("action")
        .filter(|a| !a.is_null() && **a != false);
    out["resource"] = match action {
        Some(a) => a.get("name").cloned().unwrap_or(Value::Null),
        None => Value::Null,
    };
    out
}

/// Spans grouped by trace ID, in order of first appearance.
fn traces(spans: &[SpanData], defaults: &Map<String, Value>) -> Value {
    let mut at: HashMap<&str, usize> = HashMap::new();
    let mut groups: Vec<Vec<Value>> = Vec::new();
    for span in spans {
        let next = groups.len();
        let slot = *at.entry(&span.trace_id).or_insert(next);
        if slot == next {
            groups.push(Vec::new());
        }
        groups[slot].push(dd_span(span, defaults));
    }
    Value::from(groups)
}

impl Exporter for DatadogSimpleExporter {
    fn init(&self, _broker: &ServiceBroker) {
        let (url, defaults) = (self.agent_url.clone(), self.default_tags.clone());
        self.batcher.start(Arc::new(move |spans| {
            let (url, defaults) = (url.clone(), defaults.clone());
            Box::pin(async move {
                let body = traces(&spans, &defaults).to_string();
                let headers: [(&str, &str); 1] = [("Content-Type", "application/json")];
                match post_json_with_headers(&url, &headers, &body).await {
                    Ok(status) if status >= 300 => {
                        tracing::warn!(status, "unable to upload tracing spans to Datadog")
                    }
                    Ok(status) => {
                        tracing::debug!(
                            status,
                            bytes = body.len(),
                            "tracing spans uploaded to Datadog"
                        )
                    }
                    Err(err) => tracing::warn!(%err, "unable to upload tracing spans to Datadog"),
                }
            })
        }));
    }

    fn span_finished(&self, span: &SpanData) {
        self.batcher.push(span);
    }

    fn stop(&self) {
        self.batcher.stop();
    }
}
