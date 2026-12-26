# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.7.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-outbox-sqlx-v0.7.0...moleculer-rs-outbox-sqlx-v0.7.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(outbox-sqlx)* retry failed events, fence stale deliveries and stop between messages

### Other

- *(outbox-sqlx)* say how to add the new index to a large table
- document every feature on docs.rs
- a changelog in every crate
