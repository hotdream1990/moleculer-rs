# moleculer-rs-metrics-reporters

Console, CSV and StatsD metrics reporters for moleculer-rs.

Internal crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs). Depend on `moleculer-rs` instead.

## Datadog

`DatadogReporter` needs the `datadog` feature (`metrics-datadog` in `moleculer-rs`); add `datadog-tls` (`metrics-datadog-tls`) for `https://`, which is the default Datadog URL. It reads the API key from `DATADOG_API_KEY` unless `api_key` is set.
