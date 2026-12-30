# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.1.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-nats-v1.1.1...moleculer-rs-transporter-nats-v1.1.2) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [1.1.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-nats-v1.1.0...moleculer-rs-transporter-nats-v1.1.1) - 2026-12-28

### Fixed

- *(moleculer-rs-transporter-nats)* a RESPONSE or DISCONNECT subscription without the other is read
- *(moleculer-rs-transporter-nats)* a call answered by a node that is leaving is no longer rejected

## [1.1.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-nats-v1.0.1...moleculer-rs-transporter-nats-v1.1.0) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(nats)* read a name without a password in the URL as a token

### Other

- trace IDs across nodes, CI badge and TLS of the TRANSPORTER variable
- a changelog in every crate
