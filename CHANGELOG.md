# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org).

## [Unreleased]

## [0.1.0](https://github.com/hotdream1990/moleculer-rs/releases/tag/v0.1.0) - 2026-12-17

### Added

- *(web)* alias forms, hooks reading the request, route handle and body parser options
- *(moleculer-rs)* configure the broker from URL and environment
- *(tracing)* add Zipkin, NewRelic and DatadogSimple exporters
- *(web)* add autoAliases, ETag, HTTPS and HTTP/2 to the gateway
- *(web)* add file uploads and static files to the gateway
- *(amqp10)* add TLS to the AMQP 1.0 transporter
- *(cli)* add mol, a command line and REPL for Moleculer clusters
- *(web)* add an API gateway that answers as moleculer-web
- *(amqp10)* add the AMQP 1.0 transporter
- *(serializer)* add Moleculer's JSONExt serializer
- *(macros)* take per-action and per-event options in #[action] and #[event]
- *(tracing)* add per-action and per-event tracing options
- *(core)* add naming settings, a request queue limit and more hooks
- *(core)* add headers, locals, call hooks and per-action fault options
- add the Datadog reporter and the etcd3 discoverer
- *(redis)* add RedisDiscoverer, as Moleculer's Redis discoverer
- *(core)* add services at run time, ID and error hooks, debug loggers
- *(metrics)* add Console, CSV and StatsD reporters
- *(core)* add $node.metrics, the Event metrics reporter and disable_version_check
- *(core)* add the CBOR serializer and check Notepack
- *(core)* add action visibility, as Moleculer's
- *(core)* add disable_balancer to balance with NATS and AMQP queues
- *(transporters)* add opt-in TLS for Redis, MQTT, AMQP and Kafka
- *(metrics)* match Moleculer's built-in metrics
- *(core)* port service hooks, mixins, validation and internal events
- *(transmit)* add compression and encryption transporter wrappers
- *(bench)* compare with Moleculer (Node.js) on the same machine
- *(transporters)* add MQTT, AMQP and Kafka transporters
- *(tracing)* add spans, sampling, exporters and OpenTelemetry bridge
- *(metrics)* add metric registry and Prometheus reporter
- *(transit)* add request and response streams
- *(cacher)* add memory, LRU and Redis cachers
- *(redis)* add Redis transporter
- *(tcp)* add TCP transporter with gossip discovery
- *(core)* add retry, circuit breaker, bulkhead and fallback
- *(serializer)* add MessagePack serializer
- *(transit)* connect nodes over NATS with Moleculer protocol v5
- *(core)* add service broker, services, context and service macro

### Fixed

- *(web)* answer as moleculer-web for forms, array indices and plain errors

### Other

- *(readme)* describe the relationship to Moleculer, thank only Moleculer
- *(interop)* shorten the Rust heartbeat in the discoverer passes
- *(interop)* check event groups, call chains, errors, versions, mixins and listings against Node.js
- list Redis cluster, reconnects, use middlewares and tracing exporters
- list the Moleculer parity added by the audit
- *(interop)* check action timeouts, props, metadata and binary meta
- *(core)* keep the new context features off the hot path
- list run-time services, more reporters and the debug loggers
- list $node.metrics and the Event reporter
- list visibility, CBOR, disable_balancer, namespaces and logging
- *(interop)* check namespaces with a node of another namespace
- *(core)* read JSON packets with sonic-rs on x86_64 and aarch64
- *(cargo)* drop homepage, which only repeated repository
- *(interop)* add TLS passes for Redis, MQTT, AMQP and Kafka
- do not run the README example in doctests
- remove duplicated features section
- add NestJS to the benchmarks and document the new features
- *(interop)* add a TCP pass with UDP multicast discovery
- *(interop)* check validation, ping, health, options and settings with Node.js
- *(core)* start handlers at call time and slim remote request futures
- *(core)* make local calls about 2x faster
- raise MSRV to 1.91 and mark 0.3 done
- scaffold workspace and project files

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
- Interop check against Moleculer 0.15 (Node.js) over NATS with both serializers, TCP (static and UDP discovery), Redis, MQTT, AMQP and Kafka: `interop/run.sh`.
- Action hooks: `before`, `after` and `error`, per service (`*`, names, `a|b`) and per action, run in Moleculer's order. `#[before]`, `#[after]` and `#[error]` in the macro.
- Mixins (`Service::mixin`), service `settings` (with `$secureSettings`), `metadata` and `dependencies`, all published in `INFO`.
- Params validation with Moleculer's validator schemas (`Action::params`, `#[action(params = ...)]`): the common fastest-validator rules and its error format.
- Internal events: `$broker.started`, `$broker.stopped`, `$node.connected`, `$node.updated`, `$node.disconnected`, `$node.pong`, `$services.changed`, `$transporter.connected` and `$transporter.disconnected`.
- `ServiceBroker::ping`, `ping_all`, `mcall` and `mcall_settled`; `$node.health` and `$node.options`.
- Context tracking: `BrokerBuilder::tracking` makes `stop` wait for running requests and events.
- Event `debounce` and `throttle`.
- Cache lock with stale-time refresh, `get_with_ttl` and custom key generators.
- Compression and encryption transporter wrappers (`compression`, `encryption` features), wire-compatible with Moleculer's transmit middlewares.
- TLS for the Redis, MQTT, AMQP and Kafka transporters (`redis-tls`, `mqtt-tls`, `amqp-tls`, `kafka-tls`); NATS takes `tls://` URLs.
- Metrics: rates, event emit counters, transit and transporter packet metrics, broker and registry gauges, process and OS metrics.
- `Fake` transporter: brokers in one process talk without a server, for tests.
- NestJS microservices as a third benchmark subject.
- Releases with release-plz and crates.io Trusted Publishing.

### Changed

- `ServiceBroker::call` and `call_with` pick the endpoint when called and return the request future, which keeps local calls fast.
- Minimum Rust version is 1.91.
- Services start as in Moleculer: each waits for its dependencies, runs `started`, then registers. `stop` unregisters services last.
- Service `on_started` and `on_stopped` can be called more than once; hooks run in order.

### Fixed

- Sub-second heartbeat intervals no longer fire every millisecond or miss the timeout.
