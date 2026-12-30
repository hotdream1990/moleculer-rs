# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.5.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-v0.5.0...moleculer-rs-jobs-v0.5.1) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.5.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-v0.4.0...moleculer-rs-jobs-v0.5.0) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets
- *(jobs)* JobError implements Display and Error

### Fixed

- *(jobs)* keep job results through store failures and leave other services' jobs alone

### Other

- raise core to 1.2, jobs to 0.5 and jobs-sqlx to 0.7
- a changelog in every crate

## [0.4.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-v0.3.0...moleculer-rs-jobs-v0.4.0) - 2026-12-22

How to change your code: [Migrating to 1.x](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md).

### Added

- cancel a job, report its progress, and start one without an owner

### Changed

- [**breaking**] `Jobs::start` takes a `NewJob` (kind, optional owner and meta) and gives the work a `JobContext`; `start_with_meta` is gone
- [**breaking**] `Jobs::peek` takes the owner as an `Option`, and `Job::owner` is one
- [**breaking**] `Jobs::ttl` counts from the end of a job; a running job is kept by a lease that its node renews
- [**breaking**] `NewJob`, `Limits`, `Job` and `Status` are `#[non_exhaustive]`; `Status::Cancelled` is new
