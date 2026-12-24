# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.2.3](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.2.2...moleculer-rs-web-v1.2.3) - 2026-12-24

### Fixed

- *(web)* close open connections after shutdown_timeout on stop

### Other

- how a producer learns that a stream is not read

## [1.2.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.2.1...moleculer-rs-web-v1.2.2) - 2026-12-24

### Fixed

- *(web)* keep response headers when a middleware fails

## [1.2.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.2.0...moleculer-rs-web-v1.2.1) - 2026-12-24

### Fixed

- *(web)* warn when a route of the settings replaces another

### Other

- a changelog in every crate

## [1.2.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.1.0...moleculer-rs-web-v1.2.0) - 2026-12-24

### Added

- compress responses with br, gzip or deflate, off unless set on the gateway, a route or the static files ([#78](https://github.com/hotdream1990/moleculer-rs/pull/78))

### Fixed

- no OPTIONS request calls an action: one without `Access-Control-Request-Method` is answered 204 instead of calling the `GET` alias ([#78](https://github.com/hotdream1990/moleculer-rs/pull/78))

## [1.1.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-web-v1.0.1...moleculer-rs-web-v1.1.0) - 2026-12-24

### Added

- `pathToRegexpOptions` of a route ([#76](https://github.com/hotdream1990/moleculer-rs/pull/76))
