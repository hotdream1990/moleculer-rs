# moleculer-rs-metrics-reporters

Console, CSV and StatsD metrics reporters for moleculer-rs.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

## Datadog

`DatadogReporter` needs the `datadog` feature ; add `datadog-tls` for `https://`, which is the default Datadog URL. It reads the API key from `DATADOG_API_KEY` unless `api_key` is set.
