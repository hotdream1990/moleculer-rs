# moleculer-rs-metrics-reporters

Console, CSV and StatsD metrics reporters for moleculer-rs.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

## StatsD

`StatsDReporter` sends what changed every `interval` (5 s by default) and when the broker stops: counters as what they grew by, histograms as their last observation (`ms`), so a timer gets one sample per series and interval.

## Datadog

`DatadogReporter` needs the `datadog` feature ; add `datadog-tls` for `https://`, which is the default Datadog URL. It reads the API key from `DATADOG_API_KEY` unless `api_key` is set.
