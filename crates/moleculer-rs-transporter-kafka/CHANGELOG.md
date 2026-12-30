# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.7.3](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-kafka-v0.7.2...moleculer-rs-transporter-kafka-v0.7.3) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.7.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-kafka-v0.7.1...moleculer-rs-transporter-kafka-v0.7.2) - 2026-12-28

### Fixed

- *(moleculer-rs-transporter-kafka)* a call answered just before its node leaves no longer fails

### Other

- *(kafka)* say that a message is not delivered again

## [0.7.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-kafka-v0.7.0...moleculer-rs-transporter-kafka-v0.7.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(kafka)* do not redeliver records after a failed fetch or a failed open, and report a failed first connect

### Other

- document every feature on docs.rs
- a changelog in every crate
- update the plugin crate docs to the generalised APIs
- name the plugin crates in their READMEs
