# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.9.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-amqp-v0.9.1...moleculer-rs-transporter-amqp-v0.9.2) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.9.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-amqp-v0.9.0...moleculer-rs-transporter-amqp-v0.9.1) - 2026-12-28

### Fixed

- *(moleculer-rs-transporter-amqp)* a call answered just before its node leaves no longer fails

### Other

- ask for core 1.5 inside the workspace

## [0.9.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-amqp-v0.8.0...moleculer-rs-transporter-amqp-v0.9.0) - 2026-12-26

### Changed

- [**breaking**] a request is acknowledged once its answer is sent, not when it is received, and an event of a `disable_balancer` queue once its handlers are done, as Moleculer JS does. A node that dies while handling one no longer loses it, so a handler can run again. `prefetch` (default 1) now limits how many requests of a queue a node handles at once: raise it, or set it to 0 for no limit

## [0.8.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-amqp-v0.7.0...moleculer-rs-transporter-amqp-v0.8.0) - 2026-12-26

### Added

- Debug for the AMQP transporters, without their URLs

### Fixed

- *(amqp)* keep balanced consumers across failures and reconnects, rebuild a cancelled consumer, and report a failed first connect

### Other

- document every feature on docs.rs
- a changelog in every crate
- update the plugin crate docs to the generalised APIs
- name the plugin crates in their READMEs
