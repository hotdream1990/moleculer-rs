# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.5.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-core-v1.4.0...moleculer-rs-core-v1.5.0) - 2026-12-26

### Added

- *(core)* the log level in $node.options
- *(core)* publish the version of moleculer-rs and the protocol of each node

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
