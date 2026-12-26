# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.5.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-jobs-v0.4.0...moleculer-rs-jobs-v0.5.0) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets
- *(jobs)* JobError implements Display and Error

### Fixed

- *(jobs)* keep job results through store failures and leave other services' jobs alone

### Other

- raise core to 1.2, jobs to 0.5 and jobs-sqlx to 0.7
- a changelog in every crate
