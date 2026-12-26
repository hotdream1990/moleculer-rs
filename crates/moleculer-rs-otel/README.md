# moleculer-rs-otel

OpenTelemetry bridge for moleculer-rs tracing.

Plugin crate of [moleculer-rs](https://github.com/hotdream1990/moleculer-rs): add it next to `moleculer-rs`.

A request has the same trace ID on every node, taken from the Moleculer trace ID. Parent links are exact inside a node only: the OpenTelemetry API cannot set span IDs, so links between nodes, and the first span of a trace, point to a parent that is not in the backend.
