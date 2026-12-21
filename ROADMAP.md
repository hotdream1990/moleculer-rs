# Roadmap

Every release stays wire-compatible with Moleculer 0.15 (protocol v5) and 0.14 (protocol v4).

## 0.1: core and NATS

- [x] `ServiceBroker`, services, actions, events, context
- [x] Middleware
- [x] Transit: discovery, heartbeat, request/response, events, ping
- [x] NATS transporter, JSON serializer
- [x] MessagePack serializer
- [x] Round-robin and random balancing, timeout
- [x] `$node` internal service
- [x] Interop tests against Moleculer 0.15 (Node.js)

## 0.2: fault tolerance and more transporters

- [x] TCP transporter (no external broker)
- [x] Redis transporter
- [x] Retry, circuit breaker, bulkhead, fallback
- [x] Memory, LRU and Redis cachers
- [x] CPU usage, latency and shard strategies

## 0.3: observability and streaming

- [x] OpenTelemetry tracing and Prometheus metrics
- [x] Streams
- [x] MQTT, AMQP and Kafka transporters

## 0.4: Moleculer feature parity

- [x] Action hooks, mixins, settings, metadata, dependencies
- [x] Params validation, `mcall`, `ping`, `$node.health` and `$node.options`
- [x] Internal events and context tracking (graceful stop)
- [x] Event debounce and throttle, cache lock
- [x] Compression and encryption, TLS for transporters
- [x] Metrics as in Moleculer, release tooling
- [x] Request headers, `ctx.locals`, middleware hooks for calls and events, per-action fault options
- [x] Line-by-line audit against Moleculer 0.15 and moleculer-web 0.11: options, defaults, `$node` answers, mixins, validation, metrics and gateway behaviour

## Later

- [x] API gateway like moleculer-web (routes, aliases, uploads, static files, CORS, rate limits)
- [x] CLI and REPL (`mol`), with `mol init` for a new project
- [x] Benchmarks against Moleculer (Node.js)
- Documentation site
