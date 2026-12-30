# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.7.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-mqtt-v0.7.1...moleculer-rs-transporter-mqtt-v0.7.2) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.7.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-mqtt-v0.7.0...moleculer-rs-transporter-mqtt-v0.7.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(mqtt)* fail when the broker refuses a subscription

### Other

- state the supported versions and correct the mqtt-tls advisory note
- document every feature on docs.rs
- a changelog in every crate
- update the plugin crate docs to the generalised APIs
- name the plugin crates in their READMEs
