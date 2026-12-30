# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.1.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-redis-v1.1.0...moleculer-rs-transporter-redis-v1.1.1) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [1.1.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-redis-v1.0.2...moleculer-rs-transporter-redis-v1.1.0) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(moleculer-rs-transporter-redis)* do not hold up stop for a whole command timeout when the server hangs
- *(redis)* give commands 30 s instead of 500 ms and report $transporter.error

### Other

- document every feature on docs.rs
- a changelog in every crate
