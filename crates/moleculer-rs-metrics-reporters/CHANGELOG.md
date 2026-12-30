# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.8.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-metrics-reporters-v0.8.0...moleculer-rs-metrics-reporters-v0.8.1) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.8.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-metrics-reporters-v0.7.0...moleculer-rs-metrics-reporters-v0.8.0) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(metrics-reporters)* do not drop StatsD datagrams of a flush under way at stop
- *(metrics-reporters)* send StatsD changes every 5 s, connect to IPv6 URLs and hide URL passwords
- ship the license file with every crate

### Other

- document every feature on docs.rs
- a changelog in every crate
- name the plugin crates in their READMEs
