# Roadmap

Every release stays wire-compatible with Moleculer protocol v5.

## 0.1: core and NATS

- [x] `ServiceBroker`, services, actions, events, context
- [x] Middleware
- [ ] Transit: discovery, heartbeat, request/response, events, ping
- [ ] NATS transporter, JSON and MessagePack serializers
- [x] Round-robin and random balancing, timeout
- [ ] Retry, `$node` internal service
- [ ] Interop tests against Moleculer 0.15 (Node.js)

## 0.2: fault tolerance and more transporters

- [ ] TCP transporter (no external broker) and Redis transporter
- [ ] Circuit breaker, bulkhead, fallback
- [ ] Memory, LRU and Redis cachers
- [ ] CPU usage, latency and shard strategies

## 0.3: observability and streaming

- [ ] OpenTelemetry tracing and Prometheus metrics
- [ ] Streams
- [ ] MQTT, AMQP and Kafka transporters

## Later

- API gateway, CLI and project templates, REPL
- Public benchmarks and a documentation site
