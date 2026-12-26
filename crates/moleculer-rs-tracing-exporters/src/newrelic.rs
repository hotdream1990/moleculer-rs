// Ported from moleculerjs/moleculer src/tracing/exporters/newrelic.js

use std::{sync::Arc, time::Duration};

use moleculer_rs_core::{Exporter, ServiceBroker, SpanData};
use moleculer_rs_metrics_reporters::http::post_json_with_headers;
use serde_json::{Map, Value};

use crate::{
    common::{Batcher, flatten_defaults},
    zipkin_payload::{PayloadOptions, make_payload},
};

/// Sends spans to NewRelic in Zipkin v2 format, as Moleculer's `NewRelic` exporter. The default
/// URL is `https://`, so it needs the `tls` feature.
pub struct NewRelicExporter {
    batcher: Arc<Batcher>,
    url: String,
    insert_key: String,
    opts: PayloadOptions,
    default_tags: Map<String, Value>,
}

impl std::fmt::Debug for NewRelicExporter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NewRelicExporter").finish_non_exhaustive()
    }
}

impl Default for NewRelicExporter {
    /// The base URL comes from `NEW_RELIC_TRACE_API_URL`, else `https://trace-api.newrelic.com`.
    fn default() -> Self {
        let base = std::env::var("NEW_RELIC_TRACE_API_URL")
            .unwrap_or_else(|_| "https://trace-api.newrelic.com".into());
        Self {
            batcher: Arc::new(Batcher::new(Duration::from_secs(5))),
            url: format!("{base}/trace/v1"),
            insert_key: String::new(),
            opts: PayloadOptions::default(),
            default_tags: Map::new(),
        }
    }
}

impl NewRelicExporter {
    /// The exporter with Moleculer's defaults.
    pub fn new() -> Self {
        Self::default()
    }

    /// Base URL of the NewRelic trace API.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.url = format!("{}/trace/v1", base_url.into());
        self
    }

    /// NewRelic Insert API key, sent as `Api-Key`.
    pub fn insert_key(mut self, key: impl Into<String>) -> Self {
        self.insert_key = key.into();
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
}

impl Exporter for NewRelicExporter {
    fn init(&self, _broker: &ServiceBroker) {
        let headers = vec![
            ("Content-Type".to_owned(), "application/json".to_owned()),
            ("Api-Key".to_owned(), self.insert_key.clone()),
            ("Data-Format".to_owned(), "zipkin".to_owned()),
            ("Data-Format-Version".to_owned(), "2".to_owned()),
        ];
        let (url, opts, defaults) = (self.url.clone(), self.opts, self.default_tags.clone());
        self.batcher.start(Arc::new(move |spans| {
            let (url, headers, defaults) = (url.clone(), headers.clone(), defaults.clone());
            Box::pin(async move {
                let body = Value::Array(
                    spans
                        .iter()
                        .map(|s| make_payload(s, "CONSUMER", true, opts, &defaults))
                        .collect(),
                );
                match post_json_with_headers(&url, &headers, &body.to_string()).await {
                    Ok(status) if status >= 400 => {
                        tracing::warn!(status, "unable to upload tracing spans to NewRelic")
                    }
                    Ok(status) => {
                        tracing::debug!(
                            status,
                            spans = spans.len(),
                            "tracing spans uploaded to NewRelic"
                        )
                    }
                    Err(err) => tracing::warn!(%err, "unable to upload tracing spans to NewRelic"),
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
