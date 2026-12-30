# moleculer-rs

[![CI](https://img.shields.io/github/actions/workflow/status/hotdream1990/moleculer-rs/release.yml?branch=main&label=CI)](https://github.com/hotdream1990/moleculer-rs/actions/workflows/release.yml)
[![License: MIT](https://img.shields.io/badge/license-MIT-blue.svg)](https://github.com/hotdream1990/moleculer-rs/blob/main/LICENSE)
[![MSRV](https://img.shields.io/badge/rustc-1.91+-orange.svg)](https://github.com/hotdream1990/moleculer-rs/blob/main/Cargo.toml)

A fast, lightweight microservices framework for Rust that speaks the [Moleculer](https://moleculer.services) protocol. Use it with MoleculerJS or on its own.

- **With MoleculerJS:** Rust and Node.js services share one cluster. They discover each other, call actions and exchange events over the same transporter. Add a Rust service next to the Node.js ones and leave the rest as it is.
- **Standalone:** a cluster made only of Rust services, with the same transporters, balancing, fault tolerance and caching, and no Node.js involved.

> **Status:** `moleculer-rs`, `moleculer-rs-core`, `moleculer-rs-macros`, `moleculer-rs-transmit`, the API gateway `moleculer-rs-web` and the NATS, Redis and TCP transporters are 1.x and follow semantic versioning. The other crates are 0.x: a minor release can still change their API.

## Relationship to Moleculer

moleculer-rs is an independent Rust implementation of the Moleculer microservices framework. It speaks the protocol of Moleculer 0.15 and 0.14 (v5 and v4) and follows Moleculer's behaviour for balancing, fault tolerance, caching and discovery. The API is written for Rust (traits, macros, typed params), not translated line by line. Parts of the code are derived from Moleculer (MIT). It is a community project.

## Goals

- **Compatible** with Moleculer 0.15 (protocol v5) and 0.14 (protocol v4): add Rust services to a running cluster one at a time, or build a new cluster without Node.js. See Compatibility below.
- **Small footprint**: low memory, fast startup, a single binary.
- **Modular**: compile only the transporters and features you enable.
- **Typed**: a handler takes its params as arguments or as a Rust struct; params that do not fit are refused before the handler runs.

## Quick start

```sh
cargo install moleculer-rs-cli
mol init my-app && cd my-app
cargo run
```

Open <http://localhost:3000>: a page shows the configuration, the nodes and the services of the project and calls its actions. No server is needed. `src/main.rs` is the whole project: a `greeter` service and an HTTP gateway.

### By hand

```toml
# Cargo.toml
[dependencies]
moleculer-rs = { version = "1.5", features = ["logging"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

```rust,ignore
// src/main.rs
use moleculer_rs::prelude::*;

struct Math;

#[service(name = "math")]
impl Math {
    #[action]
    async fn add(&self, a: i64, b: i64) -> Result<i64> {
        Ok(a + b)
    }

    #[action]
    async fn double(&self, ctx: Context, n: i64) -> Result<i64> {
        ctx.call_as("math.add", json!({ "a": n, "b": n })).await
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    init_logging()?;
    BrokerBuilder::from_env()?.service(Math).run().await // until Ctrl+C or SIGTERM
}
```

An argument is the param of its name, checked before the method runs; `ctx` is there when you need it, and a struct can take all the params. [More on params and results](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/calling-actions.md).

### Several nodes

Nodes find each other through a transporter. Start the same program with one, on as many machines as you like, and call it from anywhere in the cluster:

```sh
docker run -d -p 4222:4222 nats
TRANSPORTER=nats://127.0.0.1:4222 cargo run
mol call math.add '{"a":1,"b":2}'   # in another terminal
```

In code it is `.transporter(moleculer_rs::nats::Nats::new("nats://127.0.0.1:4222"))` on the builder.

More in [examples](https://github.com/hotdream1990/moleculer-rs/tree/main/crates/moleculer-rs/examples).

## Guides

- [Calling actions](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/calling-actions.md): typed params and results, a typed client, timeouts, retries, meta, streams, cache
- [Errors](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/errors.md)
- [Hooks and middlewares](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/middleware-and-hooks.md)
- [Testing services](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/testing-services.md)
- [Deployment](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/deployment.md)
- [Differences from Moleculer JS](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/differences-from-moleculer-js.md), [replacing a JS service](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/replacing-a-js-service.md)

## Compatibility

A broker speaks the protocol of one Moleculer version: 0.15 (protocol v5) by default, 0.14 (protocol v4) with `.protocol_version(ProtocolVersion::V4)` or `MOL_TRANSIT__PROTOCOL_VERSION=4`. Calls, events, streams, meta and errors are checked against 0.15.2 and 0.14.35. Moleculer 0.14 has no request and event headers, and the 0.14-only Avro, ProtoBuf and Thrift serializers and the STAN transporter are not supported.

A cluster that mixes 0.14 and 0.15 nodes needs the version check off on every node (`.disable_version_check(true)` or `MOL_TRANSIT__DISABLE_VERSION_CHECK=true` here, `transit.disableVersionCheck` in Moleculer). Calls, events and byte streams then work across the two versions, headers do not cross, and object-mode streams and stream errors are marked in different places.

## Features

- **Services**: actions, events (wildcards, groups), versions, mixins, dependencies, lifecycle and action hooks, request and response headers, params validation with Moleculer's schemas, and services added or removed at run time. [All the options](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#services).
- **Middlewares**: wrap local and remote actions, local events, outgoing calls, emits and broadcasts (local ones too), and run on broker start and stop, as Moleculer's middleware hooks.
- **Transporters**: NATS, TCP (gossip, UDP discovery), Redis (cluster too) and an in-process `Fake`, with MQTT, AMQP, AMQP 1.0 (ActiveMQ, Artemis; TLS too) and Kafka as [plugin crates](#plugin-crates); TLS; reconnects; compression and encryption compatible with Moleculer's transmit middlewares.
- **Serializers**: JSON, Moleculer's JSONExt (JS dates, buffers, maps, sets and big integers arrive as plain JSON), MessagePack (also Moleculer's Notepack) and CBOR. Which one to use, with measurements: **[Serializers](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/serializers.md)**.
- **Balancing**: round-robin, random, CPU usage, latency and shard strategies, or the transporter's own queues (`disable_balancer`, NATS and AMQP).
- **Namespaces**: several projects can share one transporter without seeing each other.
- **Discovery**: through the transporter, or through Redis or etcd3 keys like Moleculer's discoverers (`RedisDiscoverer`, or `EtcdDiscoverer` of `moleculer-rs-discoverer-etcd`, which needs `protoc` to build).
- **Fault tolerance**: timeouts, retries, circuit breaker, bulkhead, fallbacks, a limit on waiting requests, graceful stop; per broker or per action (bulkhead also per event handler), and published so Moleculer callers follow an action's retry policy and circuit breaker.
- **Caching**: memory, LRU and Redis (cluster too, crate `moleculer-rs-cacher-redis`) cachers with Moleculer's cache keys and locks, and a condition per call (`cache(enabled = ..)`). A cached action on a broker without a cacher just runs. [Event names](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#event-names), [cleaning after a write](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#cleaning-after-a-write).
- **Configuration at run time**: `BrokerBuilder::from_env()` reads the variables of `moleculer-runner` (`NODEID`, `TRANSPORTER` as a URL such as `nats://host:4222`, `SERIALIZER`, `CACHER` and more) and `MOL_<PATH>` for any option; `MOLECULER_CONFIG` loads a JSON file with Moleculer's names. One binary runs with another transporter, cacher or limits without a rebuild. **[All the variables and the features they need](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/environment-variables.md)**.
- **API gateway** (`web` feature): answers as moleculer-web does, with routes, aliases (`REST` too), whitelists, body parsers, file uploads, streamed responses, static files, CORS, rate limits, HTTPS and HTTP/2. [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#api-gateway).
- **OpenAPI** (`moleculer-rs-openapi`): an OpenAPI 3.1 document and Swagger UI of the HTTP API behind Rust and Node.js gateways, with `openapi` objects in the names of the Node.js package. [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#openapi).
- **Postgres** (`moleculer-rs-sqlx`, on sqlx 0.9: it and the crates `*-sqlx` need Rust 1.94): a pool opened and closed with the service, transactions with after-commit hooks, typed dynamic `WHERE`, and database errors with a stable `type`. [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#postgres).
- **Background jobs** (`moleculer-rs-cron`): jobs on an interval or a cron schedule, started and stopped with a service; `moleculer-rs-cron-sqlx` gives each run to one node. [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#background-jobs).
- **Outbox and mail** (`moleculer-rs-outbox-sqlx`, `moleculer-rs-mail`): a transactional outbox in Postgres that delivers after the commit with retries, and an SMTP sender whose errors say if a retry can help. [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#outbox-and-mail).
- **Jobs** (`moleculer-rs-jobs`, `moleculer-rs-jobs-sqlx`): a tracked task store (not a queue) for long work: an id with status, progress and cancel, started on one node and readable from any, with limits per owner and per kind. [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#jobs).
- **Storage** (`moleculer-rs-storage`, `moleculer-rs-storage-s3`): one trait for files over a local directory or an S3/R2 bucket, with signed and multipart uploads (the S3 one needs Rust 1.94.1). [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#storage).
- **CLI** (`mol`, crate `moleculer-rs-cli`): joins any cluster to `call`, `emit`, `broadcast`, `ping`, `bench` and list nodes, services, actions and events, one command at a time or at a prompt, like moleculer-repl; `mol init` starts a project.
- **Streams** (`Stream::channel`; `StreamSender` sends with `send`, or `try_send` from code that cannot wait, and `closed` tells a producer on the reader's node that nobody reads; the protocol cannot cancel a stream of another node; needs `moleculer-rs-core` 1.1), `mcall`, `ping`, internal events and the `$node` service (`list`, `services`, `actions`, `events`, `health`, `options`, `metrics`).
- **Observability**: metrics (Prometheus, Console, CSV, StatsD, Datadog), tracing (Zipkin, NewRelic, Datadog and an OpenTelemetry bridge that keeps the Moleculer trace ID on every node), and logs through `tracing` with `RUST_LOG` levels per module. The `Datadog` tracing exporter is Moleculer's `DatadogSimple`; there is no Jaeger exporter (use the bridge). [Details](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#observability).

### Features of `moleculer-rs`

| Feature | Adds |
| --- | --- |
| `macros`, `nats`, `simd-json` (default) | `#[service]`, the NATS transporter, faster JSON reading |
| `web` | the API gateway (`moleculer_rs::web`) |
| `redis`, `redis-tls`, `tcp` | the Redis and TCP transporters |
| `compression`, `encryption` | wrappers in `moleculer_rs::transmit`; set in code, no environment variable turns them on |
| `msgpack`, `cbor` | more serializers |
| `logging` | `init_logging` |
| `mqtt`, `amqp`, `amqp10`, `kafka` (each with `-tls`), `redis-cacher`, `etcd`, `metrics-reporters`, `prometheus`, `tracing-exporters` | let `from_env` use the plugin crates below |

### Plugin crates

`moleculer-rs` holds what is at 1.0: the broker, the macros, the NATS, Redis and TCP transporters, transmit and the API gateway. Everything else is a crate of its own, added next to it:

| Crates (`moleculer-rs-…`) | For |
| --- | --- |
| `transporter-mqtt`, `-amqp`, `-amqp10`, `-kafka` | More transporters |
| `cacher-redis` | Redis cacher |
| `discoverer-etcd` | Discovery through etcd |
| `openapi` | OpenAPI document and Swagger UI of the gateway |
| `metrics-prometheus`, `metrics-reporters` | Metrics |
| `tracing-exporters`, `otel` | Tracing |
| `sqlx`, `rate-limit-sqlx`, `cron`, `cron-sqlx`, `outbox-sqlx`, `mail`, `jobs`, `jobs-sqlx`, `storage`, `storage-s3` | Postgres, jobs, mail and files |

```toml
moleculer-rs = "1"
moleculer-rs-transporter-kafka = "0.7"
```

```rust,ignore
use moleculer_rs_transporter_kafka::Kafka;

let broker = ServiceBroker::builder().transporter(Kafka::new("kafka://127.0.0.1:9092"));
```

Coming from 0.12 or 0.13 ([all that changed](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md)): drop the feature, add the crate, and change `moleculer_rs::kafka` to `moleculer_rs_transporter_kafka` (the same for the others; `redis_cacher` is `moleculer_rs_cacher_redis`, `reporters` is `moleculer_rs_metrics_reporters`, `prometheus` is `moleculer_rs_metrics_prometheus`, `etcd` is `moleculer_rs_discoverer_etcd`). `BrokerBuilder::from_env()` and `transporter_from_url` make the MQTT, AMQP or Kafka transporter, the Redis cacher and the other plugins of the variables when `moleculer-rs` has their [feature](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/features-in-detail.md#configuration-at-run-time).

## Performance

What a Rust service costs next to a Moleculer one, measured on the same machine. Linux in Docker, each server on one thread (Node.js by nature, Rust on Tokio's current-thread runtime) held to 2 CPUs while the load generator and NATS run on their own, 1000 calls in flight, JSON, median of five runs of 5 s ([details and how to run](https://github.com/hotdream1990/moleculer-rs/tree/main/bench)):

| | Moleculer (Node.js) | NestJS (Node.js) | moleculer-rs |
|---|--:|--:|--:|
| Local calls per second | 4.4 M | n/a | 4.8 M |
| Local events per second | 1.4 M | n/a ¹ | 5.1 M |
| Remote calls per second, 1000 in flight | 361 k | 215 k | 802 k |
| Remote call p99 latency, 1000 in flight | 4,675 µs | 9,382 µs | 2,609 µs |
| Server CPU per 10,000 remote calls | 35 ms | 53 ms | 14 ms |
| Server memory under load | 95 MB | 116 MB | 6.5 MB |
| Startup | 66 ms | 154 ms | 2.7 ms |
| Installed size, runtime included | 128 MB | 126 MB | 4.9 MB |

¹ NestJS has no in-process service bus; see the benchmark notes.

### Tuning a service

The numbers above run on one thread, as Node.js does. For a service of your own:

- Choose the Tokio runtime by how you scale: `#[tokio::main(flavor = "current_thread")]` for several small instances (the cheapest per request, but a blocking call stops the process), the default multi-thread runtime for one process that should use all cores.
- Try [mimalloc](https://crates.io/crates/mimalloc) as the global allocator: 10 to 35 percent less CPU on replies with data.
- Build replies with `object!`, which moves values in, instead of `json!`, which copies them.

Measurements and details: [docs/tuning.md](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/tuning.md).

Running a Rust service next to Moleculer JS ones, or in place of one: [docs/replacing-a-js-service.md](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/replacing-a-js-service.md).

gRPC services behind actions: [docs/grpc-services.md](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/grpc-services.md).

Python services in the same cluster, with a third-party port of Moleculer: [docs/python-services.md](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/python-services.md).

## Roadmap

See [ROADMAP.md](https://github.com/hotdream1990/moleculer-rs/blob/main/ROADMAP.md).

## Contributing

See [CONTRIBUTING.md](https://github.com/hotdream1990/moleculer-rs/blob/main/CONTRIBUTING.md).

## License

[MIT](https://github.com/hotdream1990/moleculer-rs/blob/main/LICENSE). Portions are derived from [Moleculer](https://github.com/moleculerjs/moleculer) (MIT).

Thanks to the Moleculer project and its contributors.
