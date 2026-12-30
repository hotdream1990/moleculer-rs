# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.5.3](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-cron-sqlx-v0.5.2...moleculer-rs-cron-sqlx-v0.5.3) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core, moleculer-rs-sqlx

## [0.5.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-cron-sqlx-v0.5.1...moleculer-rs-cron-sqlx-v0.5.2) - 2026-12-28

### Fixed

- *(moleculer-rs-cron-sqlx)* claim runs without errors when the default isolation is stricter than read committed

## [0.5.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-cron-sqlx-v0.5.0...moleculer-rs-cron-sqlx-v0.5.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(cron-sqlx)* keep the latest claim of each job when old claims are deleted

### Other

- match the kept latest cron claim and the jobs a process still runs
- a changelog in every crate
