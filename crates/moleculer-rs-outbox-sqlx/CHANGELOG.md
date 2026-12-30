# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.7.3](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-outbox-sqlx-v0.7.2...moleculer-rs-outbox-sqlx-v0.7.3) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core, moleculer-rs-sqlx

## [0.7.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-outbox-sqlx-v0.7.1...moleculer-rs-outbox-sqlx-v0.7.2) - 2026-12-28

### Fixed

- *(moleculer-rs-outbox-sqlx)* a failing delete of finished messages waits for its turn instead of running on every poll
- *(moleculer-rs-outbox-sqlx)* record deliveries when the default isolation is stricter than read committed
- *(outbox-sqlx)* old finished messages are deleted in batches, so a large backlog clears
- *(outbox-sqlx)* ensure_table no longer blocks writes on a complete table

### Other

- how to move from 0.12 or 0.13 to 1.x

## [0.7.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-outbox-sqlx-v0.7.0...moleculer-rs-outbox-sqlx-v0.7.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(outbox-sqlx)* retry failed events, fence stale deliveries and stop between messages

### Other

- *(outbox-sqlx)* say how to add the new index to a large table
- document every feature on docs.rs
- a changelog in every crate

## [0.7.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-outbox-sqlx-v0.6.0...moleculer-rs-outbox-sqlx-v0.7.0) - 2026-12-22

How to change your code: [Migrating to 1.x](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md).

### Changed

- [**breaking**] `Delivery::blank` and `Worker::blank_on_skip` are `clear` and `clear_on_skip`, and take what each column is left with: `Clear::to("body", "''")` for the `text NOT NULL` columns that `blank` was for
- [**breaking**] `Delivery` is a struct: use `sent()`, `skip(reason)` and `fail(reason)`; `Message` and `IdType` are `#[non_exhaustive]`
- [**breaking**] with a cron lock, the job of a table other than `outbox` is named `outbox:<table>`
