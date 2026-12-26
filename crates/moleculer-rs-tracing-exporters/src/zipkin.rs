// Ported from moleculerjs/moleculer src/tracing/exporters/zipkin.js

use std::{sync::Arc, time::Duration};

use moleculer_rs_core::{Exporter, ServiceBroker, SpanData};
use moleculer_rs_metrics_reporters::http::post_json_with_headers;
use serde_json::{Map, Value};

use crate::{
    common::{Batcher, flatten_defaults},
    zipkin_payload::{PayloadOptions, make_payload},
};

/// Sends spans to Zipkin in the v2 JSON format, as Moleculer's `Zipkin` exporter.
pub struct ZipkinExporter {
    batcher: Arc<Batcher>,
    url: String,
    headers: Vec<(String, String)>,
    opts: PayloadOptions,
    default_tags: Map<String, Value>,
}

impl std::fmt::Debug for ZipkinExporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ZipkinExporter").finish_non_exhaustive()
    }
}

impl Default for ZipkinExporter {
    /// The base URL comes from `ZIPKIN_URL`, else `http://localhost:9411`.
    fn default() -> Self {
        Self {
            batcher: Arc::new(Batcher::new(Duration::from_secs(5))),
            url: url(
                &std::env::var("ZIPKIN_URL").unwrap_or_else(|_| "http://localhost:9411".into())
            ),
            headers: vec![("Content-Type".into(), "application/json".into())],
            opts: PayloadOptions::default(),
            default_tags: Map::new(),
        }
    }
}

fn url(base: &str) -> String {
    format!("{base}/api/v2/spans")
}

impl ZipkinExporter {
    /// The exporter with Moleculer's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Base URL of the Zipkin server. Default: `$ZIPKIN_URL` or `http://localhost:9411`.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.url = url(&base_url.into());
        self
    }

    /// Time between two uploads; zero never uploads. Default: 5 s.
    pub fn interval(mut self, interval: Duration) -> Self {
        self.batcher = Arc::new(Batcher::new(interval));
        self
    }

    /// The `debug` and `shared` properties of the payload.
    pub fn payload_options(mut self, opts: PayloadOptions) -> Self {
        self.opts = opts;
        self
    }

    /// Tags added to every span (flattened to strings).
    pub fn default_tags(mut self, tags: Map<String, Value>) -> Self {
        self.default_tags = flatten_defaults(&tags);
        self
    }

    /// Request headers, replacing the default `Content-Type: application/json`.
    pub fn headers(mut self, headers: Vec<(String, String)>) -> Self {
        self.headers = headers;
        self
    }
}

impl Exporter for ZipkinExporter {
    fn init(&self, _broker: &ServiceBroker) {
        let (url, headers) = (self.url.clone(), self.headers.clone());
        let (opts, defaults) = (self.opts, self.default_tags.clone());
        self.batcher.start(Arc::new(move |spans| {
            let (url, headers, defaults) = (url.clone(), headers.clone(), defaults.clone());
            Box::pin(async move {
                let body = Value::Array(
                    spans
                        .iter()
                        .map(|s| make_payload(s, "SERVER", false, opts, &defaults))
                        .collect(),
                );
                match post_json_with_headers(&url, &headers, &body.to_string()).await {
                    Ok(status) if status >= 400 => {
                        tracing::warn!(status, "unable to upload tracing spans to Zipkin")
                    }
                    Ok(status) => {
                        tracing::debug!(
                            status,
                            spans = spans.len(),
                            "tracing spans uploaded to Zipkin"
                        )
                    }
                    Err(err) => tracing::warn!(%err, "unable to upload tracing spans to Zipkin"),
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
