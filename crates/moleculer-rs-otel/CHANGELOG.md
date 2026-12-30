# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.8.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-otel-v0.8.1...moleculer-rs-otel-v0.8.2) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.8.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-otel-v0.8.0...moleculer-rs-otel-v0.8.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(otel)* keep the Moleculer trace ID on the first span of a trace

### Other

- *(otel)* drop an unused dependency
- a changelog in every crate
- name the plugin crates in their READMEs
