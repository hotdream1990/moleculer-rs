# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.7.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-sqlx-v0.7.1...moleculer-rs-jobs-sqlx-v0.7.2) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core, moleculer-rs-sqlx

## [0.7.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-sqlx-v0.7.0...moleculer-rs-jobs-sqlx-v0.7.1) - 2026-12-28

### Fixed

- *(moleculer-rs-jobs-sqlx)* no conflict errors from job updates under a stricter default isolation
- *(jobs-sqlx)* job limits hold when the database defaults to a stricter isolation level
- *(jobs-sqlx)* ensure_table no longer locks an up to date table

### Other

- how to move from 0.12 or 0.13 to 1.x
- release ([#93](https://github.com/hotdream1990/moleculer-rs/pull/93))

## [0.7.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-sqlx-v0.6.0...moleculer-rs-jobs-sqlx-v0.7.0) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(jobs-sqlx)* do not apply per_owner to jobs without an owner

### Other

- match the kept latest cron claim and the jobs a process still runs
- raise core to 1.2, jobs to 0.5 and jobs-sqlx to 0.7
- document every feature on docs.rs
- a changelog in every crate

## [0.6.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-sqlx-v0.5.0...moleculer-rs-jobs-sqlx-v0.6.0) - 2026-12-22

How to change your code: [Migrating to 1.x](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md).

### Changed

- [**breaking**] the table changes when the service starts: the column `progress` is added and `owner` may be null. Make the change in a migration first if the database user does not own the table
