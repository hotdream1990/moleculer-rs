# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.1.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-tcp-v1.1.0...moleculer-rs-transporter-tcp-v1.1.1) - 2026-12-30

### Other

- update if-addrs to 0.16 (was 0.15)
- updated the following local packages: moleculer-rs-core

## [1.1.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-transporter-tcp-v1.0.2...moleculer-rs-transporter-tcp-v1.1.0) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(moleculer-rs-transporter-tcp)* connect to a node on this machine when it is heard on several interfaces
- *(tcp)* announce on every interface and show why a packet was refused

### Other

- a changelog in every crate
