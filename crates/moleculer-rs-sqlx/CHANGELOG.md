# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.6.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-sqlx-v0.6.0...moleculer-rs-sqlx-v0.6.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(sqlx)* send $pg.disconnected when the server refuses new connections

### Other

- *(sqlx)* the pool is not a sqlx PgPool, and drop unpublished measurements
- document every feature on docs.rs
- a changelog in every crate
