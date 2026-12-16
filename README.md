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

## Performance

Same machine, one thread each, NATS on localhost ([details and how to run](https://github.com/hotdream1990/moleculer-rs/tree/main/bench)):

| | Moleculer (Node.js) | moleculer-rs |
|---|--:|--:|
| Local calls per second | 5.2 M | 7.2 M |
| Local events per second | 1.7 M | 5.2 M |
| Remote calls per second, 100 in flight | 236 k | 428 k |
| Remote call p99 latency, 100 in flight | 924 µs | 387 µs |
| Server memory under load | 79 MB | 8 MB |
| Startup | 96 ms | 7 ms |

## Roadmap

See [ROADMAP.md](https://github.com/hotdream1990/moleculer-rs/blob/main/ROADMAP.md).

## Contributing

See [CONTRIBUTING.md](https://github.com/hotdream1990/moleculer-rs/blob/main/CONTRIBUTING.md).

## License

[MIT](https://github.com/hotdream1990/moleculer-rs/blob/main/LICENSE). Portions are derived from [Moleculer](https://github.com/moleculerjs/moleculer) (MIT).

moleculer-rs is a community project and is not affiliated with MoleculerJS. Thanks to [avencera/moleculer-rs](https://github.com/avencera/moleculer-rs) for the earlier Rust implementation.
