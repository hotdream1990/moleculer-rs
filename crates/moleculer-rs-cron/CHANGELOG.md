# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.3.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-cron-v0.3.1...moleculer-rs-cron-v0.3.2) - 2026-12-30

### Other

- update jiff to 1.1 (was 0.2)
- updated the following local packages: moleculer-rs-core

## [0.3.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-cron-v0.3.0...moleculer-rs-cron-v0.3.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(cron)* do not stall until the old time after the clock is set back
- *(cron)* run a claimed run when the stop arrives during the claim, instead of losing it
- *(cron)* keep the interval slots of earlier versions, so a rolling upgrade does not double runs
- *(cron)* no skipped or repeated runs, startup runs once per cluster and waits for the broker

### Other

- *(cron)* wrap long lines
- a changelog in every crate
