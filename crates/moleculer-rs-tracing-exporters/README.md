# moleculer-rs-tracing-exporters

Zipkin, NewRelic and Datadog (`DatadogSimpleExporter`) tracing exporters for moleculer-rs, ported from Moleculer. Add one with `Tracing::exporter`.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

Spans are buffered and sent in a background task every `interval` (5 s by default; zero never sends). A failed upload is logged as a warning and the batch is dropped. Stopping the broker does not send what is still buffered, up to one `interval` of spans. `https://` URLs, the default of NewRelic, need the `tls` feature.
