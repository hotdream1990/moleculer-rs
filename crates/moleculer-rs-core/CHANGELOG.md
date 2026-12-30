# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.6.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.6.0...moleculer-rs-core-v1.6.1) - 2026-12-30

### Other

- *(moleculer-rs-core)* stream chunks of bytes stay bytes, sent as binary data in MessagePack and CBOR

## [1.6.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.5.1...moleculer-rs-core-v1.6.0) - 2026-12-30

### Added

- *(macros)* typed client of a service with `client = MathClient`

### Other

- *(cbor)* convert while serializing, with cbor2

## [1.5.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.5.0...moleculer-rs-core-v1.5.1) - 2026-12-28

### Fixed

- *(moleculer-rs-core)* a node late with its heartbeat keeps its streamed answers, and a stream closed for overflow ends
- *(moleculer-rs-core)* streams end when a call is dropped mid-send, when the broker stops, and stay closed after an overflow
- *(moleculer-rs-core)* stopped hooks run after a started hook still running, not before it
- *(moleculer-rs-core)* a streamed answer stops when the node reading it leaves
- *(moleculer-rs-core)* with tracking, stop sends the answers of finished requests before DISCONNECT
- *(moleculer-rs-core)* limit the out-of-order stream chunks held by a node to an estimated 64 MiB
- *(moleculer-rs-core)* refuse a request under the node's own ID for a protected action unless the node sent it

### Other

- *(moleculer-rs-core)* rewrap the rustdoc of stop
- add the changelog sections of moleculer-rs 1.7.0, core 1.5.0 and cli 0.13.0

## [1.5.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.4.0...moleculer-rs-core-v1.5.0) - 2026-12-26

### Added

- *(core)* the log level in $node.options
- *(core)* publish the version of moleculer-rs and the protocol of each node

## [1.4.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.3.0...moleculer-rs-core-v1.4.0) - 2026-12-26

### Added

- let a transporter acknowledge a message once it is handled: `receive_tracked` and `Cluster::until_connected`

## [1.3.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.2.0...moleculer-rs-core-v1.3.0) - 2026-12-26

### Added

- `Context::param`, `Context::call_as` and `BrokerBuilder::run`

## [1.2.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.1.0...moleculer-rs-core-v1.2.0) - 2026-12-26

### Added

- *(core)* implement Debug for the public types
- *(core)* let option loaders change single fields of the builder

### Fixed

- *(core)* make start wait for a running stop
- *(core)* fail start and add_service on a params schema that does not compile
- *(core)* record panicked and cancelled handlers in metrics and spans, and sort histogram buckets
- *(core)* warn when a pattern gives up on a value
- *(core)* support every General_Category in \p{..} patterns
- *(core)* check equal fields after the fields they refer to
- *(core)* cancel a background cache refresh after the lock ttl
- *(core)* end streams and waiting calls cleanly and apply node changes in order
- *(core)* keep integers beyond 2^53 exact with the CBOR serializer
- *(core)* ignore standard field names in Error::with_extra and show hook changes to error hooks
- *(core)* isolate failing event targets and panicking handlers
- *(core)* keep reply streams, fallback meta and the request ID across calls
- *(core)* make start and stop safe to overlap, fail or repeat
- *(core)* keep the strategy of an action or event when services change
- *(core)* report the process rss right on large memory pages

### Other

- AMQP 1.0 on RabbitMQ 4, and which transporters balance
- raise core to 1.2, jobs to 0.5 and jobs-sqlx to 0.7
- *(core)* note that Meta::get returns Some for a null value
- cron startup runs, claims, node limit and call_local
- document every feature on docs.rs
- *(core)* say where CPU usage is measured

## [1.1.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.0.6...moleculer-rs-core-v1.1.0) - 2026-12-24

### Added

- *(core)* StreamSender::try_send and StreamSender::closed

### Other

- a changelog in every crate

## [1.0.6](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.0.5...moleculer-rs-core-v1.0.6) - 2026-12-24

### Fixed

- print an Error on one readable line with `{:?}` ([#76](https://github.com/hotdream1990/moleculer-rs/pull/76))
