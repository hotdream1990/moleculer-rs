# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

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
