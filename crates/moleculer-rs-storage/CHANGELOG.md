# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.3.2](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-storage-v0.3.1...moleculer-rs-storage-v0.3.2) - 2026-12-30

### Other

- updated the following local packages: moleculer-rs-core

## [0.3.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-storage-v0.3.0...moleculer-rs-storage-v0.3.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(storage)* copying or renaming onto a directory no longer reports the source as not found
- *(storage)* give temporary files unique names and treat directory keys as absent

### Other

- a changelog in every crate

## [0.3.0](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-storage-v0.2.0...moleculer-rs-storage-v0.3.0) - 2026-12-22

How to change your code: [Migrating to 1.x](https://github.com/hotdream1990/moleculer-rs/blob/main/docs/migrating-to-1.md).

### Added

- list, ranged and streamed reads, signed GET

### Changed

- [**breaking**] `LocalStorage` keeps `.upload` and `.part` keys below `.staging/` only when `staging_suffixes` says so
- [**breaking**] `Storage::url` percent-encodes the key: pass it as it is
- [**breaking**] `ObjectOptions` and `ObjectHead` are `#[non_exhaustive]`: use their constructors and setters
