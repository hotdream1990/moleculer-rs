# moleculer-rs-tracing-exporters

Zipkin, NewRelic and Datadog (`DatadogSimpleExporter`) tracing exporters for moleculer-rs, ported from Moleculer. Add one with `Tracing::exporter`.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead (`tracing-exporters` feature).

Spans are buffered and sent in a background task every `interval` (5 s by default; zero never sends). A failed upload is logged as a warning and the batch is dropped. `https://` URLs, the default of NewRelic, need the `tls` feature (`tracing-exporters-tls` in `moleculer-rs`).
