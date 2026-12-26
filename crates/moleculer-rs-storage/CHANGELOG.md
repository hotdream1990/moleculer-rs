# Changelog

All notable changes are documented here. The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and the project uses [Semantic Versioning](https://semver.org). Changes not listed here are in the git history.

## [Unreleased]

## [0.3.1](https://github.com/hotdream1990/moleculer-rs/compare/moleculer-rs-storage-v0.3.0...moleculer-rs-storage-v0.3.1) - 2026-12-26

### Added

- Debug for transporters, stores, reporters and other plugin types, without secrets

### Fixed

- *(storage)* copying or renaming onto a directory no longer reports the source as not found
- *(storage)* give temporary files unique names and treat directory keys as absent

### Other

- a changelog in every crate
