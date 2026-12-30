# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [1.4.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-macros-v1.3.1...moleculer-rs-macros-v1.4.0) - 2026-12-30

### Added

- *(macros)* typed client of a service with `client = MathClient`

## [1.3.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-macros-v1.3.0...moleculer-rs-macros-v1.3.1) - 2026-12-28

### Fixed

- *(macros)* a param named ctx whose type is a user's Ctx or Context compiles again
- *(macros)* keep clippy quiet on event handlers
- *(macros)* report a late ctx and a wrong handler return type where they are written

## [1.3.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-macros-v1.2.1...moleculer-rs-macros-v1.3.0) - 2026-12-26

### Added

- the arguments of a handler are the params of their names, and `ctx` is optional

## [1.2.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-macros-v1.2.0...moleculer-rs-macros-v1.2.1) - 2026-12-26

### Fixed

- *(moleculer-rs-macros)* accept a JSON array as a params string again
- *(moleculer-rs-macros)* report mistakes in a service block at compile time

### Other

- a changelog in every crate
