# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.6.3](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-sqlx-v0.6.2...moleculer-rs-sqlx-v0.6.3) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.6.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-sqlx-v0.6.1...moleculer-rs-sqlx-v0.6.2) - 2026-12-28

### Fixed

- *(moleculer-rs-sqlx)* add retry_conflicts for statements refused under a stricter default isolation
- *(sqlx)* after-commit hooks run with the connection already back in the pool

### Other

- how to move from 0.12 or 0.13 to 1.x

## [0.6.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-sqlx-v0.6.0...moleculer-rs-sqlx-v0.6.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(sqlx)* send $pg.disconnected when the server refuses new connections

### Other

- *(sqlx)* the pool is not a sqlx PgPool, and drop unpublished measurements
- document every feature on docs.rs
- a changelog in every crate

## [0.6.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-sqlx-v0.5.0...moleculer-rs-sqlx-v0.6.0) - 2026-12-22

How to change your code: [Migrating to 1.x](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md).

### Changed

- [**breaking**] `PgOptions` is `#[non_exhaustive]`: `PgOptions::new(url).max_connections(20)` in place of a struct literal
