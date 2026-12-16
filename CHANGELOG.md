# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org).

## [Unreleased]

### Added

- Workspace with the `moleculer-rs`, `moleculer-rs-core`, `moleculer-rs-macros` and `moleculer-rs-transporter-nats` crates.
- `ServiceBroker` with builder, lifecycle (`start`, `stop`, `run`), `call`, `emit`, `broadcast` and `broadcast_local`.
- Services with actions, events (wildcards, groups) and `started`/`stopped` hooks; versioned names.
- `Context` with typed params, meta, call level, request ID, parent ID, caller and nested calls.
- Round-robin and random strategies, preferring local endpoints.
- `Middleware` trait and a built-in timeout with distributed deadlines.
- Moleculer-compatible errors.
- Fault tolerance: `RetryPolicy` (exponential backoff, per-call `retries`), `CircuitBreaker` (broadcasts `$circuit-breaker.*` events), `Bulkhead` and fallbacks (per action, or a per-call fallback response).
- `#[service]` macro with `#[action]` (`timeout`, `fallback`), `#[event]`, `#[started]` and `#[stopped]`.
- Transit over Moleculer protocol v5: discovery, `INFO`, heartbeats, node expiry, remote calls and events, `PING`/`PONG`, graceful `DISCONNECT`.
- `Transporter` trait and the NATS transporter (`nats` feature).
- TCP transporter (`tcp` feature): nodes connect directly and find each other by gossip, from static `urls` or UDP multicast. No message broker needed.
- Redis, MQTT, AMQP and Kafka transporters (`redis`, `mqtt`, `amqp`, `kafka` features), all pure Rust.
- JSON serializer, and MessagePack (`msgpack` feature).
- Cachers: `MemoryCacher`, `MemoryLruCacher` and `RedisCacher` (`redis-cacher` feature), with cache keys that match Moleculer's. Actions opt in with `Action::cache` or `#[action(cache = ...)]`.
- CPU usage, latency and shard strategies. Shard picks the same node as Moleculer for the same key. Heartbeats carry the measured CPU usage (Linux; `null` elsewhere).
- Streams, wire-compatible with Moleculer 0.15: send one with `CallOptions::stream`, read it from `Context::stream`, answer with `Context::reply_stream` and receive it with `ServiceBroker::call_stream`. Bytes or object mode.
- Metrics: request and event metrics named as in Moleculer, custom metrics, and a Prometheus reporter (`prometheus` feature).
- Tracing: spans with sampling that continue across nodes, custom spans, event and console exporters, and an OpenTelemetry bridge (`otel` feature).
- Benchmarks against Moleculer (Node.js) on the same machine: `bench/run.sh`.
- `preserve-order` feature: keep JSON object keys in arrival order, for cache keys shared with Moleculer JS.
- Shared `Meta`: changes made by a handler flow back to the caller, also across nodes.
- `wait_for_services`.
- `$node` internal service: `list`, `services`, `actions`, `events`.
- Interop check against Moleculer 0.15 (Node.js) over NATS with both serializers, TCP, Redis, MQTT, AMQP and Kafka: `interop/run.sh`.

### Changed

- `ServiceBroker::call` and `call_with` pick the endpoint when called and return the request future, which keeps local calls fast.
- Minimum Rust version is 1.91.
