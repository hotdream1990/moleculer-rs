# moleculer-rs

[![CI](https://github.com/hotdream1990/moleculer-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/hotdream1990/moleculer-rs/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/hotdream1990/moleculer-rs/blob/main/LICENSE)
[![MSRV](https://img.shields.io/badge/rustc-1.91+-orange.svg)](https://github.com/hotdream1990/moleculer-rs/blob/main/Cargo.toml)

A fast, lightweight microservices framework for Rust, wire-compatible with [Moleculer](https://moleculer.services) (protocol v5).

Rust and Node.js services can share one cluster: they discover each other, call actions and exchange events over the same transporter.

> **Status:** early development. The API will change before 1.0. Not ready for production.

## Goals

- **Compatible** with Moleculer 0.15 nodes (protocol v5), so services can move to Rust one at a time.
- **Small footprint**: low memory, fast startup, a single binary.
- **Modular**: compile only the transporters and features you enable.
- **Typed**: action params and responses are checked at compile time.

## Features

- **Services**: actions, events (wildcards, groups), versions, settings, metadata, mixins, dependencies, lifecycle and action hooks (`before`, `after`, `error`), params validation with Moleculer's schemas.
- **Transporters**: NATS, TCP (gossip, UDP discovery), Redis, MQTT, AMQP, Kafka and an in-process `Fake`; TLS; compression and encryption compatible with Moleculer's transmit middlewares.
- **Serializers**: JSON and MessagePack.
- **Balancing**: round-robin, random, CPU usage, latency and shard strategies.
- **Fault tolerance**: timeouts, retries, circuit breaker, bulkhead, fallbacks, graceful stop.
- **Caching**: memory, LRU and Redis cachers with Moleculer's cache keys and locks.
- **Streams**, `mcall`, `ping`, internal events and the `$node` service (`list`, `services`, `actions`, `events`, `health`, `options`).
- **Observability**: metrics with a Prometheus reporter, tracing with an OpenTelemetry bridge.

```rust
use moleculer_rs::prelude::*;

struct Math;

#[service(name = "math")]
impl Math {
    #[action(params = r#"{ "a": "number", "b": "number" }"#)]
    async fn add(&self, ctx: Context) -> Result<f64> {
        Ok(ctx.params["a"].as_f64().unwrap_or(0.0) + ctx.params["b"].as_f64().unwrap_or(0.0))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = ServiceBroker::builder()
        .transporter(moleculer_rs::nats::Nats::new("nats://127.0.0.1:4222"))
        .service(Math)
        .build();
    broker.start().await?;
    println!("{}", broker.call("math.add", json!({ "a": 1, "b": 2 })).await?);
    broker.stop().await
}
```

More in [examples](https://github.com/hotdream1990/moleculer-rs/tree/main/crates/moleculer-rs/examples).

## Features

- **Services**: actions, events (wildcards, groups), versions, settings, metadata, mixins, dependencies, lifecycle and action hooks (`before`, `after`, `error`), params validation with Moleculer's schemas.
- **Transporters**: NATS, TCP (gossip, UDP discovery), Redis, MQTT, AMQP, Kafka and an in-process `Fake`; TLS; compression and encryption compatible with Moleculer's transmit middlewares.
- **Serializers**: JSON and MessagePack.
- **Balancing**: round-robin, random, CPU usage, latency and shard strategies.
- **Fault tolerance**: timeouts, retries, circuit breaker, bulkhead, fallbacks, graceful stop.
- **Caching**: memory, LRU and Redis cachers with Moleculer's cache keys and locks.
- **Streams**, `mcall`, `ping`, internal events and the `$node` service (`list`, `services`, `actions`, `events`, `health`, `options`).
- **Observability**: metrics with a Prometheus reporter, tracing with an OpenTelemetry bridge.

```rust
use moleculer_rs::prelude::*;

struct Math;

#[service(name = "math")]
impl Math {
    #[action(params = r#"{ "a": "number", "b": "number" }"#)]
    async fn add(&self, ctx: Context) -> Result<f64> {
        Ok(ctx.params["a"].as_f64().unwrap_or(0.0) + ctx.params["b"].as_f64().unwrap_or(0.0))
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let broker = ServiceBroker::builder()
        .transporter(moleculer_rs::nats::Nats::new("nats://127.0.0.1:4222"))
        .service(Math)
        .build();
    broker.start().await?;
    println!("{}", broker.call("math.add", json!({ "a": 1, "b": 2 })).await?);
    broker.stop().await
}
```

More in [examples](https://github.com/hotdream1990/moleculer-rs/tree/main/crates/moleculer-rs/examples).

## Performance

Same machine, one thread each, NATS on localhost, JSON ([details and how to run](https://github.com/hotdream1990/moleculer-rs/tree/main/bench)):

| | Moleculer (Node.js) | NestJS (Node.js) | moleculer-rs |
|---|--:|--:|--:|
| Local calls per second | 5.4 M | n/a | 7.2 M |
| Local events per second | 1.7 M | n/a ¹ | 8.0 M |
| Remote calls per second, 100 in flight | 246 k | 143 k | 418 k |
| Remote call p99 latency, 100 in flight | 863 µs | 1,429 µs | 395 µs |
| Server memory under load | 79 MB | 108 MB | 9 MB |
| Startup | 90 ms | 170 ms | 9 ms |

¹ NestJS has no in-process service bus; see the benchmark notes.

## Roadmap

See [ROADMAP.md](https://github.com/hotdream1990/moleculer-rs/blob/main/ROADMAP.md).

## Contributing

See [CONTRIBUTING.md](https://github.com/hotdream1990/moleculer-rs/blob/main/CONTRIBUTING.md).

## License

[MIT](https://github.com/hotdream1990/moleculer-rs/blob/main/LICENSE). Portions are derived from [Moleculer](https://github.com/moleculerjs/moleculer) (MIT).

moleculer-rs is a community project and is not affiliated with MoleculerJS. Thanks to [avencera/moleculer-rs](https://github.com/avencera/moleculer-rs) for the earlier Rust implementation.
